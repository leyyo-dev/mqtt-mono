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
  OnBootstrap,
  OnServe,
  OnShutdown,
  provider,
  tasks,
} from '@leyyo/core';
import type { MqttBase } from './base.ts';
import { MqttUnavailableError } from './errors/mqtt-unavailable.error.ts';
import { MqttBrokerProvider } from './broker.ts';
import { mqtts } from './pool.ts';
import { mqttPublishers } from './publisher.ts';
import { mqttSubscribers } from './subscriber.ts';
import { mqttRelay } from './relay.ts';

// The pool with the methods the package uses itself.

/**
 * Puts the broker of the process, when one is attached, into the lifecycle: it listens at
 * bootstrap, before the connections open, and closes at shutdown, after them. The broker gets a
 * non-critical health check, `mqtt-broker-<name>`, through `healthChecks` of `@leyyo/core`: it
 * listens, and what it depends on answers (`checkHealth` of the provider). Joins the
 * application when the package is imported; never call it yourself.
 */
@Injectable()
export class MqttBrokerHost {
  /** Starts listening; never in an isolated worker, which only runs one call (common-1463). */
  @OnBootstrap()
  async start(): Promise<void> {
    if (mqttRelay.isActive) {
      return;
    }
    const broker = provider.find(MqttBrokerProvider);
    if (broker === undefined) {
      return;
    }
    const name = `mqtt-broker-${broker.name}`;
    if (!healthChecks.has(name)) {
      // Non-critical, as the connections are: a broker that does not listen, or whose shared
      // store is away, makes the service `DEGRADED`.
      healthChecks.register({ name, critical: false, check: () => broker.checkHealth() });
    }
    await broker.listen();
  }

  /** Disconnects the clients and stops listening. */
  @OnShutdown({ after: [lazyRef(() => MqttHost)] })
  async stop(): Promise<void> {
    await provider.find(MqttBrokerProvider)?.close();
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
    mqttPublishers.declare(container);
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
  private _registerChecks(): void {
    for (const connection of mqtts.list()) {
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
  private _specOf(mqtt: MqttBase): ConnectionSpec {
    return {
      area: 'mqtt',
      name: mqtt.name,
      open: () => mqtt.connect(),
      probe: () => connections.probe(mqtt),
      restore: () => this._restore(mqtt.name),
      unavailable: () =>
        new MqttUnavailableError({ connection: mqtt.name, driver: mqtt.tech, op: 'down' }),
      direction: mqtt.direction,
      isEager: mqtt.$leyyo.isEager(),
    };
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
