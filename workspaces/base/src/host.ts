import {
  closing,
  type Connection,
  connections,
  type ConnectionSpec,
  containerOf,
  healthChecks,
  type HookCall,
  Injectable,
  lazyRef,
  logger,
  OnBootstrap,
  OnReady,
  OnServe,
  OnShutdown,
  OnVerify,
  provider,
  tasks,
} from '@leyyo/core';
import { mqttAttachWatch } from './attach-watch.ts';
import { mqttBrokerAttachWatch } from './broker-attach-watch.ts';
import type { MqttBase } from './base.ts';
import { MqttUnavailableError } from './errors/mqtt-unavailable.error.ts';
import { MqttBrokerProvider } from './broker.ts';
import { mqtts } from './pool.ts';
import { mqttPublishers } from './publisher.ts';
import { mqttSubscribers } from './subscriber.ts';
import { mqttRelay } from './relay.ts';

const log = logger.named('leyyo.mqtt.MqttHost');

/**
 * Puts the broker of the process, when one is attached, into the lifecycle: it listens at
 * bootstrap, before the connections open, and closes at shutdown, after them. The broker gets a
 * non-critical health check, `mqtt-broker-<name>`, through `healthChecks` of `@leyyo/core`: it
 * listens, and what it depends on answers (`checkHealth` of the provider). A broker attached
 * after `start` ran (inside a bootstrap hook that runs after it, or while the application runs)
 * joins the same way as it is attached, and a connection that opens meanwhile waits for its
 * listen. Joins the application when the package is imported; never call it yourself.
 */
@Injectable()
export class MqttBrokerHost {
  /** The listen of a broker attached after `start`, not waited for yet. */
  private _late: Promise<unknown>[] = [];
  /** Whether the start still waits for a late one (`connectLate` at `verify` has not run). */
  private _isStarting = true;

  /**
   * Starts listening; never in an isolated worker, which only runs one call (common-1463). From
   * here to the shutdown a broker joins as it is attached (record-39).
   */
  @OnBootstrap()
  async start(): Promise<void> {
    if (mqttRelay.isActive) {
      return;
    }
    const broker = provider.find(MqttBrokerProvider);
    this._late = [];
    this._isStarting = true;
    // The area holds one broker: the watch is told only when none was attached in time.
    mqttBrokerAttachWatch.watch((b) => {
      this._startLate(b);
    });
    if (broker === undefined) {
      return;
    }
    this._registerCheck(broker);
    await broker.listen();
  }

  /**
   * Waits for the listen of a broker attached after `start` (inside a bootstrap or a ready hook):
   * a broker that cannot listen stops the start here with its own error, as in `start`. Runs at
   * `ready` and again at `verify`, after every ready hook, each time before `connectLate` of
   * `MqttHost`; a broker attached later still joins (its failure logged as an error). A caller
   * outside a lifecycle runs it after `start`.
   * @throws {unknown} The error of the broker's `listen`, as it is.
   */
  @OnReady()
  @OnVerify()
  async connectLate(call?: HookCall): Promise<void> {
    if (mqttRelay.isActive) {
      return;
    }
    try {
      while (this._late.length > 0) {
        const batch = this._late;
        this._late = [];
        const failed = (await Promise.allSettled(batch)).find((r) => r.status === 'rejected');
        if (failed !== undefined) {
          throw failed.reason;
        }
      }
    } finally {
      if (call?.stage !== 'ready') {
        this._isStarting = false;
      }
    }
  }

  /** Waits for a late listen still going on, then disconnects the clients and stops listening. */
  @OnShutdown({ after: [lazyRef(() => MqttHost)] })
  async stop(): Promise<void> {
    const pending = mqttBrokerAttachWatch.pending();
    mqttBrokerAttachWatch.unwatch();
    this._late = [];
    // A close in the middle of a listen would leave the port to whichever ends last.
    await pending;
    await provider.find(MqttBrokerProvider)?.close();
  }

  /**
   * Brings a broker attached after `start` into the lifecycle, in the attach itself: its health
   * check is registered and it starts listening at once, the one listen it gets (the area told
   * the host once, and `start` found no broker). The listen is noted for the connections, which
   * wait for it before they open, waited for by `connectLate` during the start and logged as an
   * error after it.
   */
  private _startLate(broker: MqttBrokerProvider): void {
    this._registerCheck(broker);
    // A listen that throws instead of rejecting fails the same way.
    const starting = (async (): Promise<unknown> => broker.listen())();
    mqttBrokerAttachWatch.listening(starting);
    if (this._isStarting) {
      // `connectLate` reads the error; this copy keeps one nobody waits for from being unhandled.
      starting.catch(() => undefined);
      this._late.push(starting);
      return;
    }
    starting.catch((e: unknown) => {
      log.error('An MQTT broker attached after the start failed to listen', e, {
        broker: broker.name,
        driver: broker.tech,
      });
    });
  }

  /** The non-critical health check of the broker, once per process. */
  private _registerCheck(broker: MqttBrokerProvider): void {
    const name = `mqtt-broker-${broker.name}`;
    if (!healthChecks.has(name)) {
      // Non-critical, as the connections are: a broker that does not listen, or whose shared
      // store is away, makes the service `DEGRADED`.
      healthChecks.register({ name, critical: false, check: () => broker.checkHealth() });
    }
  }
}

/**
 * Puts the MQTT connections into the lifecycle: a connection with a subscriber (or an eager one)
 * opens at bootstrap, once the broker of the process listens, any other on its first publish; all
 * close at shutdown. Every connection gets a non-critical health check,
 * `mqtt-<name>`, through `healthChecks` of `@leyyo/core`: the server answers its ping and every
 * subscriber of the pod takes messages (a down one makes the check `DOWN`, so the service
 * `DEGRADED`), with the subscribers in its details, and `mqttMetrics` measures the messages;
 * both reach the endpoints once the application plugs a health and metrics package into the core.
 * A connection attached after `connect` ran (inside a bootstrap hook that runs after it, or while
 * the application runs) joins the same way as it is attached, with the subscribers and publishers
 * that name it.
 * Joins the application when the package is imported; never call it yourself.
 */
@Injectable()
export class MqttHost {
  /** Removes the main thread's side of the relay of isolated workers. */
  private _unserve: (() => void) | undefined;
  /**
   * The connections left closed at bootstrap for `serve`: a persistent session with subscribers,
   * whose server sends its queue as soon as it opens (common-1774).
   */
  private _deferred: ConnectionSpec[] = [];
  /** The starts of the connections attached after `connect`, not waited for yet. */
  private _late: Promise<unknown>[] = [];
  /** Whether the start still waits for the late ones (`connectLate` at `verify` has not run). */
  private _isStarting = true;

  /**
   * Reads the config of every attached connection (a wrong config stops the start, opened or not),
   * prepares the subscribers, opens the connections a subscriber uses and the eager ones
   * (`.configure({ eager: true })`, `MQTT_<DRIVER>_EAGER`, `MQTT_EAGER`), registers their health
   * checks and declares the publishers; the subscribers subscribe in `serve`, and a connection
   * that keeps a persistent session for subscribers opens there (its server sends the queue at
   * once). Any other connection opens on
   * its first publish (its driver loads its library then), and its health check is `UP` until then.
   * A required connection that fails stops the start; an optional one (`.optional()`) is tried
   * again in the background, and its subscribers subscribe once it is back (the restore of its
   * connection, run again with backoff while one fails; a developer error drops it; its check is
   * `DOWN` meanwhile). In a task of `leyyo run` the subscribers are not mounted (`tasks.isTask`):
   * the publishers are declared and the task may publish, but nothing takes messages. It also
   * registers the main thread's side of the relay that publishes for isolated workers
   * (`isolated.relay` of `@leyyo/core`); in an isolated worker it does nothing: the worker opens no
   * connection, mounts no subscriber, and its publishes go to the main thread.
   * A subscriber or a publisher of a connection that is not attached yet waits for it until
   * `connectLate` at `verify`, which refuses the ones still left (`leyyo.mqtt.not-found`).
   * @throws {DeveloperError} `leyyo.mqtt.eager-request` for `MQTT_EAGER=true` on a connection of
   * the request scope, and the checks of `mqttSubscribers.prepare` (`leyyo.mqtt.request-inbound`),
   * and `mqttPublishers.declare`.
   */
  @OnBootstrap({ after: [MqttBrokerHost] })
  async connect(): Promise<void> {
    if (mqttRelay.isActive) {
      // An isolated worker opens no connection and mounts no subscriber: its publishes go to the
      // main thread's connections (common-1463).
      return;
    }
    this._unserve?.();
    this._unserve = mqttRelay.serve((name) => mqtts.get(name));
    mqtts.$leyyo.verify();
    const list = mqtts.list();
    // From here on a connection joins as it is attached (record-39).
    this._late = [];
    this._isStarting = true;
    mqttAttachWatch.watch((m) => {
      this._startLate(m);
    });
    // Read and checked at start, also for a connection that opens later.
    list.forEach((m) => m.$leyyo.options());
    const specs = list.map((m) => this._specOf(m));
    specs.forEach((s) => connections.register(s));
    // The handlers of the application this host runs in, not every class of the process.
    const container = containerOf(this);
    // The subscribers first: they decide which connections open at start.
    if (!tasks.isTask) {
      mqttSubscribers.prepare({ container });
    }
    // A persistent session sends its queue as soon as it opens, to the handlers registered by
    // `prepare`: such a connection with subscribers opens in `serve`, once the checks passed.
    this._deferred = tasks.isTask
      ? []
      : specs.filter(
          (s) =>
            mqtts.get(s.name).$leyyo.isPersistent() &&
            connections.find('mqtt', s.name)?.hasInbound === true,
        );
    await connections.startAll(specs.filter((s) => !this._deferred.includes(s)));
    this._registerChecks();
    // Connection by connection: the publishers of one not attached yet are declared as it is
    // attached.
    list.forEach((m) => {
      mqttPublishers.declare(container, m.name);
    });
  }

  /**
   * Waits for the connections attached after `connect` (inside a bootstrap or a ready hook): the
   * config of each was read as it was attached, its subscribers prepared and its publishers
   * declared, and it opened then when it has a subscriber or is eager (one that keeps a persistent
   * session for subscribers is left for `serve`, as one attached in time). A wrong config, a
   * required connection that cannot open or a declaration that is refused stops the start here, as
   * in `connect`. Runs at `ready` and again at `verify`, after every ready hook; at `verify` a
   * subscriber or a publisher whose connection is still not attached stops the start, as it did
   * at bootstrap. A connection attached later still joins (its failure logged as an error). A
   * caller outside a lifecycle runs it between `connect` and `serve`.
   * @throws {ConfigLoadError}, the errors of a connection's open, the checks of
   * `mqttSubscribers.prepare` and `mqttPublishers.declare`, and {DeveloperError}
   * `leyyo.mqtt.not-found`.
   */
  @OnReady({ after: [MqttBrokerHost] })
  @OnVerify({ after: [MqttBrokerHost] })
  async connectLate(call?: HookCall): Promise<void> {
    if (mqttRelay.isActive) {
      return;
    }
    try {
      while (this._late.length > 0) {
        const batch = this._late;
        this._late = [];
        const failed = (await Promise.allSettled(batch)).find((r) => r.status === 'rejected');
        if (failed !== undefined) {
          throw failed.reason;
        }
      }
      if (call?.stage !== 'ready') {
        this._assertAttached();
      }
    } finally {
      if (call?.stage !== 'ready') {
        this._isStarting = false;
      }
    }
  }

  /**
   * Brings a connection attached after `connect` into the lifecycle: known to `connections` at
   * once, so its first publish opens it; the rest (`_joinLate`) in the background, waited for by
   * `connectLate` during the start and logged as an error after it.
   */
  private _startLate(mqtt: MqttBase): void {
    const spec = this._specOf(mqtt, false);
    connections.register(spec);
    this._registerChecks([mqtt]);
    // After the code that attached it, as the rest of a setup written right after `.attach()`.
    const starting = Promise.resolve().then(() => this._joinLate(mqtt));
    if (this._isStarting) {
      // `connectLate` reads the error; this copy keeps one nobody waits for from being unhandled.
      starting.catch(() => undefined);
      this._late.push(starting);
      return;
    }
    starting.catch((e: unknown) => {
      log.error('An MQTT connection attached after the start failed', e, {
        connection: mqtt.name,
        driver: mqtt.tech,
      });
    });
  }

  /**
   * What `connect` does for a connection attached in time, for one attached late, in its order:
   * the config read, its subscribers prepared (they decide whether it opens), the connection
   * started and its publishers declared. A
   * connection that keeps a persistent session for subscribers is left for `serve`, which opens
   * it and subscribes its subscribers with the others; one attached after the start has none
   * (`connectLate` refused the subscribers and publishers of a connection still missing at
   * `verify`).
   */
  private async _joinLate(mqtt: MqttBase): Promise<void> {
    mqtt.$leyyo.options();
    if (!tasks.isTask) {
      mqttSubscribers.prepareLate(mqtt.name);
    }
    const spec = this._specOf(mqtt);
    if (
      !tasks.isTask &&
      mqtt.$leyyo.isPersistent() &&
      connections.find('mqtt', mqtt.name)?.hasInbound === true
    ) {
      this._deferred.push(spec);
    } else {
      await connections.start(spec);
    }
    mqttPublishers.declare(containerOf(this), mqtt.name);
  }

  /**
   * Refuses a subscriber or a publisher whose connection was not attached by the end of the start.
   * @throws {DeveloperError} `leyyo.mqtt.not-found`.
   */
  private _assertAttached(): void {
    const named = [
      ...(tasks.isTask ? [] : mqttSubscribers.unattached()),
      ...mqttPublishers.connections(containerOf(this)),
    ];
    for (const name of named) {
      mqtts.get(name);
    }
  }

  /**
   * Subscribes the subscribers once every check of the start passed (common-1774), so a start that
   * fails never takes a message. A subscriber that cannot subscribe still fails the start.
   * @throws {DeveloperError} the checks of `mqttSubscribers.mount`.
   */
  @OnServe()
  async serve(): Promise<void> {
    if (!mqttRelay.isActive && !tasks.isTask) {
      const deferred = this._deferred;
      this._deferred = [];
      await connections.startAll(deferred);
      await mqttSubscribers.mount({ container: containerOf(this) });
    }
  }

  /**
   * Closes every connection, then forgets the subscribers; one that fails to close keeps no other
   * open. The connections close first, without unsubscribing: a persistent session (`clean:
   * false`) keeps its subscriptions on the server and the messages queued for them while the
   * service is away. Each close waits for the messages its subscribers are handling; under the
   * lifecycle (`call`) each close gets half of the hook's `timeoutMs` as its budget (`MqttBase.close`).
   */
  @OnShutdown()
  async close(call?: HookCall): Promise<void> {
    this._unserve?.();
    this._unserve = undefined;
    mqttAttachWatch.unwatch();
    this._late = [];
    connections.stop('mqtt');
    const budget = call === undefined ? undefined : Math.max(1, Math.floor(call.timeoutMs / 2));
    // One failed close never stops the others, and it is logged, never swallowed.
    // A close builds nothing: a setup left without .attach() was never started.
    await Promise.all(
      mqtts.$leyyo
        .attached()
        .map((c) => closing.quietly(() => c.close(budget), { area: 'mqtt', connection: c.name })),
    );
    await mqttSubscribers.stop();
  }

  /** A non-critical health check per connection, once per process. */
  private _registerChecks(list: readonly MqttBase[] = mqtts.list()): void {
    for (const connection of list) {
      const name = `mqtt-${connection.name}`;
      if (!healthChecks.has(name)) {
        healthChecks.register({
          name,
          critical: false,
          ...this._connectionOf(connection.name),
          // A connection left for its first publish is UP, with the subscribers held back on it.
          idleDetails: () => this._heldOf(connection.name),
          check: async () => {
            await connection.ping();
            return this._subscribersOf(connection);
          },
        });
      }
    }
  }

  /** How `connections` opens a connection, and when (its direction, whether it is eager). */
  private _specOf(mqtt: MqttBase, isEager = mqtt.$leyyo.isEager()): ConnectionSpec {
    return {
      area: 'mqtt',
      name: mqtt.name,
      open: () => this._open(mqtt),
      probe: () => connections.probe(mqtt),
      restore: () => this._restore(mqtt.name),
      unavailable: () =>
        new MqttUnavailableError({ connection: mqtt.name, driver: mqtt.tech, op: 'down' }),
      direction: mqtt.direction,
      isEager,
    };
  }

  /**
   * Opens a connection, once a broker of the process attached late listens (or failed to): a
   * connection to it attached with it, or used first in the same turn, finds its port. Without
   * such a listen going on it opens at once.
   */
  private _open(mqtt: MqttBase): Promise<void> {
    const listening = mqttBrokerAttachWatch.pending();
    return listening === undefined ? mqtt.connect() : listening.then(() => mqtt.connect());
  }

  /** The subscribers held back on a connection, for its check; `undefined` without any. */
  private _heldOf(mqtt: string): { held: readonly string[] } | undefined {
    const held = mqttSubscribers.held(mqtt);
    return held.length === 0 ? undefined : { held };
  }

  /**
   * Subscribes the subscribers that waited for a connection that was down (not in a task of
   * `leyyo run`): the restore of its connection, run by the core each time it is back and again
   * with backoff while one of them fails.
   */
  private async _restore(connection: string): Promise<void> {
    if (!tasks.isTask) {
      await mqttSubscribers.mountWaiting(connection);
    }
  }

  /**
   * The subscribers of a connection for its check: `DOWN` when one is down (it should take
   * messages and does not) or one still waits for the connection (`waiting`: it takes nothing
   * though the connection answers), with every subscriber, the held ones (waiting for
   * `mqttSubscribers.start`, never down) and the waiting ones in the details; nothing (`UP`) when
   * the pod has none of them.
   */
  private _subscribersOf(
    mqtt: MqttBase,
  ): { status: 'UP' | 'DOWN'; details: Record<string, unknown> } | undefined {
    const running = mqtt.subscribers();
    const held = this._heldOf(mqtt.name);
    const waiting = mqttSubscribers.waiting(mqtt.name);
    if (running.length === 0 && held === undefined && waiting.length === 0) {
      return undefined;
    }
    return {
      status: running.some((r) => r.status === 'down') || waiting.length > 0 ? 'DOWN' : 'UP',
      details: {
        ...(running.length === 0 ? {} : { subscribers: running }),
        ...held,
        ...(waiting.length === 0 ? {} : { waiting }),
      },
    };
  }

  /** The state of a connection for its health check, once it was opened. */
  private _connectionOf(name: string): { connection?: Connection } {
    const connection = connections.find('mqtt', name);
    return connection === undefined ? {} : { connection };
  }
}
