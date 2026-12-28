import {
  callSignal,
  asl,
  builtin,
  compileHandler,
  connections,
  container as globalContainer,
  defineEndpoint,
  defineHost,
  DeveloperError,
  isolated,
  type IsolatedTarget,
  lazyFqnOf,
  lazyHost,
  lazyRecords,
  logger,
  messagingPolicyTool,
  nameOf,
  registry,
  setupError,
  stereotypes,
  token,
  type AnyClass,
  type CompileOptions,
  type HandlerPlan,
  type LazyEntryLike,
  type LazyHost,
  type LazyHostData,
  type LazyRecord,
  type MessagingTarget,
  testResets,
} from '@leyyo/core';
import type {
  MqttMessage,
  MqttQos,
  MqttRegistration,
  MqttSubscribeOptions,
  MqttSubscription,
} from './base.ts';
import { MqttUnavailableError } from './errors/mqtt-unavailable.error.ts';
import type { MqttFormat } from './mqtt-format.ts';
import { mqtts, type MqttRef } from './pool.ts';
import { mqttTopic } from './topic.ts';
import { FQN } from './leyyo/namespace.ts';

const log = logger.named(FQN.of('MqttSubscriberPool'));

/**
 * A subscriber method: prepared for `mount`, or of an optional connection that is down, subscribed
 * once it is back.
 */
interface WaitingSubscriber {
  /** The class name of a decorated subscriber, the FQN of a lazy one. */
  readonly name: string;
  readonly connection: string;
  readonly options: MqttSubscribeOptions;
  /**
   * Its registration on the connection, made before the connection opens (`prepare`) or when it
   * starts waiting: a message the server sends at once (a persistent session's queue, also after
   * an optional connection comes back) finds its handler.
   */
  readonly registration?: MqttRegistration;
}

/** A subscriber class compiled by `prepare`: its methods, subscribed by `mount` or `start`. */
interface PreparedSubscriber {
  /** The class name of a decorated subscriber, the FQN of a lazy one. */
  readonly name: string;
  readonly connection: string;
  readonly methods: readonly WaitingSubscriber[];
}

/** The `@OnTopic` methods of a subscriber class, compiled: the plan of each and what it gives. */
interface CompiledMethod {
  readonly plan: HandlerPlan;
  readonly spec: OnTopicSpec;
}

/**
 * A lazy subscriber, its class loaded on its first message: declared with `mqttSubscribers.lazy`,
 * or a class of `@Lazy()` known from its record (`src/leyyo/gen/lazy.ts` of `leyyo extract`).
 */
interface LazySubscriber {
  readonly options: MqttLazySubscriberOptions;
  /** What the loaded class runs: the plan of each declared filter. */
  readonly host: LazyHost<ReadonlyMap<string, HandlerPlan>>;
  /**
   * Known from its record: its class keeps the declaration (`@MqttSubscriber`, `@OnTopic`),
   * compared with the record when it loads; one of `mqttSubscribers.lazy` declares nothing on its
   * class.
   */
  readonly isRecorded: boolean;
  /**
   * The `@OnTopic` methods of a recorded subscriber, as its record gives them: one subscription
   * each, with its own options, as a decorated class subscribes them.
   */
  readonly specs?: readonly OnTopicSpec[];
  /** The compile options of `prepare`, which the load of the class uses. */
  compile: CompileOptions;
  /**
   * The class of a subscriber of `@Lazy() @Isolated()` (its record says `isolated`): every message
   * runs in a worker thread of its own (`isolated.run`), which loads the class; this process
   * never does.
   */
  readonly isolated?: IsolatedTarget;
}

/** The name of the invoker that handles a message of an isolated subscriber in its worker thread. */
const MESSAGE_INVOKER = 'leyyo.mqtt.message';

/** Options of `@MqttSubscriber`; they hold for every topic of the class. */
export interface MqttSubscriberOptions {
  /** The MQTT connection it listens on; `main` when left out. */
  readonly mqtt?: MqttRef;
}

/** Options of `@OnTopic`. */
export interface OnTopicOptions {
  /** The highest QoS to receive with; 1 by default. */
  readonly qos?: MqttQos;
  /** A shared subscription: one subscriber of the group gets each message. */
  readonly group?: string;
  /** Why the subscriber is there, in a few words; it goes to the central application with it. */
  readonly reason?: string;
  /** How the payload is read; `json` by default. */
  readonly format?: MqttFormat;
}

/**
 * Options of `mqttSubscribers.lazy`: those of `@MqttSubscriber` and `@OnTopic`, and the filters
 * its `@OnTopic` methods handle, read at start without importing the class (its one declaration).
 * Each filter makes a subscription of its own with these options, as a decorated class has one per
 * `@OnTopic` method.
 */
export interface MqttLazySubscriberOptions extends MqttSubscriberOptions, OnTopicOptions {
  /**
   * The filters, by themselves or by their policy, subscribed at start; a message goes to the
   * `@OnTopic` method of the class that names the filter it matched, and the class names no other.
   */
  readonly filters: readonly MessagingTarget[];
}

/** What `@OnTopic` keeps. */
interface OnTopicSpec extends OnTopicOptions {
  readonly filters: readonly MessagingTarget[];
}

/** The message a subscriber method handles: `ctx.get(MQTT_MESSAGE)` for its topic and headers. */
export const MQTT_MESSAGE = token<MqttMessage>(FQN.of('MqttMessage'));

declare module '@leyyo/core' {
  interface StereotypeMap {
    'mqtt-subscriber': true;
  }
}

// The registry is global and tests load the package again, so it is defined once.
if (!stereotypes.has('mqtt-subscriber')) {
  stereotypes.define('mqtt-subscriber', {
    description: 'A class that handles the messages of MQTT topics',
    suffix: 'subscriber',
    overrides: ['service', 'host'],
  });
}

/**
 * The registry context of MQTT handlers. A message of MQTT comes from a device or another outside
 * caller, so it has a context of its own: its writes follow the field rules, unlike an `event` of
 * the service's own broker. Newer `@leyyo/core` lists it among its built-in contexts; adding it
 * again changes nothing.
 */
const MQTT_CONTEXT = 'mqtt';
registry.defineContext(MQTT_CONTEXT);

const subscriberDef = builtin(FQN.of('MqttSubscriber'), () =>
  defineHost<MqttSubscriberOptions | undefined>({
    fqn: FQN.of('MqttSubscriber'),
    context: MQTT_CONTEXT,
    stereotype: 'mqtt-subscriber',
  }),
);

const onTopicDef = builtin(FQN.of('OnTopic'), () =>
  defineEndpoint<OnTopicSpec>({
    fqn: FQN.of('OnTopic'),
    context: MQTT_CONTEXT,
    validate: ({ filters }) => {
      if (filters.length === 0) {
        throw new DeveloperError('leyyo.mqtt.no-filters', '@OnTopic takes at least a filter', {
          hint: 'A subscriber method without a filter would receive nothing; the server refuses an empty SUBSCRIBE.',
          fix: "Give one filter or a list: @OnTopic('devices/+/telemetry') or @OnTopic(['alerts/#', 'devices/+/status']).",
        });
      }
      filters.forEach((f) => {
        mqttTopic.assertFilter(messagingPolicyTool.nameOf(f));
      });
    },
  }),
);

/**
 * A class whose `@OnTopic` methods handle the messages of MQTT topics, the MQTT side of a
 * controller. Subscribers are injectable.
 * ```ts
 * @MqttSubscriber()
 * export class TelemetrySubscriber {
 *   @OnTopic('devices/+/telemetry', { qos: 1, group: 'telemetry-writer' })
 *   @Input(TelemetryDto)
 *   async received(data: TelemetryDto, ctx: HandlerContext): Promise<void> { ... }
 * }
 * ```
 */
export const MqttSubscriber = subscriberDef.factory((options?: MqttSubscriberOptions) =>
  subscriberDef.decorate(options),
);

/** What `@OnTopic` keeps of its arguments; the record of a lazy subscriber is read with it too. */
const onTopicSpecOf = (
  filters: MessagingTarget | readonly MessagingTarget[],
  options: OnTopicOptions = {},
): OnTopicSpec => ({
  ...options,
  filters: Array.isArray(filters)
    ? [...(filters as readonly MessagingTarget[])]
    : [filters as MessagingTarget],
});

/**
 * A method of an `@MqttSubscriber` that handles the messages of filters (`devices/+/telemetry`,
 * `alerts/#`). The data goes through `@Input` first; data that does not pass it is logged and
 * dropped. A filter may be given by its policy (`MessagingPolicy` of `@leyyo/core`, its `target`
 * the filter): `@OnTopic(DeviceTelemetry)`; a service outside its readers is refused at bootstrap.
 * Its arguments are kept as written (`lazyRecords.keepArgs`), so the record of a `@Lazy()`
 * subscriber compares with them.
 */
export const OnTopic = onTopicDef.factory(
  (...args: [filters: MessagingTarget | readonly MessagingTarget[], options?: OnTopicOptions]) =>
    onTopicDef.decorate(lazyRecords.keepArgs(onTopicSpecOf(...args), args)),
);

/** Options of `mqttSubscribers.mount`. */
export interface MqttSubscriberMountOptions extends CompileOptions {
  /**
   * The subscriber classes; by default every `@MqttSubscriber` class of `container` (the global one by
   * default), so an application with its own `classes` mounts only its own.
   */
  readonly subscribers?: readonly AnyClass[];
}

/** The MQTT subscribers of the process: subscribed once, after the connections are open. */
export interface MqttSubscriberPool {
  /**
   * Compiles the subscriber methods, before any connection opens: each class becomes an inbound
   * user of its connection (`use(cls, 'inbound')` of `@leyyo/core`), so the connection opens at
   * start, and `mount` subscribes it. The subscribers of a connection whose listeners are off
   * (`listeners: false`, `MQTT_<DRIVER>_LISTENERS=off`, `MQTT_LISTENERS=off`) are held back
   * instead, logged once at `info`, until `start`; such a connection may not keep a persistent
   * session (`clean: false`). `MqttHost` calls it once the start's checks passed (`@OnServe`).
   * A subscriber whose connection, given by its name, is not attached yet is compiled and kept
   * (`unattached`) until `prepareLate` of its connection; `mount` refuses the ones still left
   * (`leyyo.mqtt.not-found`).
   * @throws {DeveloperError} `leyyo.mqtt.persistent-held-back` for held-back subscribers on a
   * connection with a persistent session, `leyyo.mqtt.duplicate-filter`,
   * `leyyo.core.connections.inbound-on-outbound` for a subscriber of an outbound driver, and the
   * checks of `compileHandler`; for a lazy subscriber `leyyo.mqtt.lazy-without-unit` when no unit
   * lists its FQN, and `leyyo.mqtt.lazy-declared-twice` for its class imported before the start
   * with options on `@MqttSubscriber` or `@OnTopic`; `leyyo.mqtt.duplicate-subscriber` for a
   * record that `mqttSubscribers.lazy` declares too, `leyyo.mqtt.no-filters` for a record without a
   * filter, `leyyo.mqtt.request-inbound` for a subscriber on a connection of the request scope,
   * and the checks of a filter.
   *
   * A class of `@Lazy()` with a record (`lazyRecords.of('mqtt-subscriber')`, registered by
   * `src/leyyo/gen/lazy.ts`) subscribes from the record, importing nothing, one subscription per
   * `@OnTopic` method with its options as a decorated class does, and loads on its first message;
   * its class is compared with the record then (`lazyRecords.verify`: a stale record is a developer
   * warning, and a message of a recorded filter its class no longer handles fails like any handler
   * failure). Such a class loaded at start anyway is mounted as an eager subscriber, from its class,
   * and compared with its record there.
   */
  prepare(options?: MqttSubscriberMountOptions): void;
  /**
   * Declares a lazy subscriber: a subscriber known by the FQN of its class (or its `lazyEntry`
   * handle), subscribed at start like any subscriber (an inbound user of its connection), while its
   * file is imported only when its first message comes. The FQN is an entry of a unit
   * (`defineUnit` of `@leyyo/core`), loaded through the catalog into the application's container;
   * the class has `@Fqn(fqn)`, `@MqttSubscriber()` without options and `@OnTopic` methods without
   * options that name exactly the declared filters. Each filter makes a subscription of its own
   * with these options, so a class whose methods name one filter each runs the subscriptions a
   * decorated class (or its `@Lazy()` record) runs, one per method. A load that fails fails that message like any handler failure: it is logged and
   * acknowledged (QoS 1 and 2), and the next message loads again; the subscription never stops
   * for it. A class mounted with `@MqttSubscriber` alone stays eager. Called before the
   * application starts (where the units are defined).
   * ```ts
   * mqttSubscribers.lazy('velo.devices.TelemetrySubscriber', {
   *   filters: ['devices/+/telemetry'],
   *   group: 'telemetry-writer',
   * });
   * ```
   * @throws {DeveloperError} `leyyo.mqtt.invalid-subscriber` for a malformed FQN,
   * `leyyo.mqtt.no-filters`, the checks of a filter, `leyyo.mqtt.duplicate-subscriber` for an FQN
   * declared already, `leyyo.mqtt.lazy-after-start` once the subscribers were prepared.
   */
  lazy(entry: LazyEntryLike, options: MqttLazySubscriberOptions): void;
  /**
   * Subscribes each prepared method with its filters (`prepare` runs first, with these options,
   * when nothing was prepared); the class becomes a user of its connection. A subscriber of an
   * optional connection that is down waits for it (`mountWaiting`). `MqttHost` calls it at
   * bootstrap.
   * @throws {DeveloperError} the checks of `prepare` and of `subscribe`, and
   * `leyyo.mqtt.not-found` for a subscriber whose connection is still not attached (nothing is
   * subscribed then).
   */
  mount(options?: MqttSubscriberMountOptions): Promise<void>;
  /**
   * Takes in the subscribers that `prepare` kept for a connection attached after it (record-39),
   * as `prepare` does for one attached in time: each becomes an inbound user of the connection, so
   * it opens at its start, and is registered on it before it opens, or is held back when its
   * listeners are off. The next `mount` subscribes them. `MqttHost` calls it as the connection is
   * attached, after it made the connection known to `connections`. After `mount` there is nothing
   * to take in: `mount` refused what was left, so a connection attached while the application runs
   * has no prepared subscriber.
   * @throws {DeveloperError} `leyyo.core.connections.inbound-on-outbound`,
   * `leyyo.mqtt.request-inbound` and `leyyo.mqtt.persistent-held-back`, as `prepare`.
   */
  prepareLate(mqtt: string): void;
  /**
   * The names of the connections that prepared subscribers name and that are not attached, each
   * once.
   */
  unattached(): readonly string[];
  /**
   * Starts the subscribers held back at start (`prepare`), of one connection or of all; their
   * connection opens when it is not open yet. A subscriber of an optional connection that is down
   * waits for it. Called by the application (a command, a hub message) when the pod should take
   * messages.
   * @throws {MqttUnavailableError} what `subscribe` throws for a required connection, and its other
   * errors.
   */
  start(connection?: string): Promise<void>;
  /** The subscriber classes held back at start, of one connection or of all, not started yet. */
  held(connection?: string): readonly string[];
  /**
   * Subscribes the subscribers of an optional connection that was down when they were mounted: the
   * restore of the connection (`ConnectionSpec.restore` of `@leyyo/core`), run by the core each
   * time it is back. A subscriber that cannot subscribe keeps waiting with its registration; the
   * first error comes out, so the core runs it again with backoff (an unavailable error marks the
   * connection down, and its return runs it again). A developer error (a mistake of the setup)
   * never heals: that subscriber is dropped and logged as `error`.
   * @throws {Error} the first error of a subscriber that could not subscribe.
   */
  mountWaiting(connection: string): Promise<void>;
  /** The subscriber classes waiting for their connection to take them, of one connection or of all. */
  waiting(connection?: string): readonly string[];
  /** Stops every subscription; `MqttHost` calls it at shutdown, before the connections close. */
  stop(): Promise<void>;
  /**
   * The running subscriptions, one per `@OnTopic` method; one per filter of a subscriber of
   * `mqttSubscribers.lazy`.
   */
  list(): MqttSubscription[];
  /**
   * Only for tests: forgets the subscriptions, the prepared, held and waiting subscribers without
   * stopping them.
   */
  $testReset(): void;
}

class MqttSubscriberPoolImpl implements MqttSubscriberPool {
  private readonly _subscriptions: MqttSubscription[] = [];
  private readonly _waiting: WaitingSubscriber[] = [];
  /** The subscribers `prepare` compiled for `mount`. */
  private _prepared: PreparedSubscriber[] | undefined;
  /** The subscribers held back at start, until `start`. */
  private readonly _held: PreparedSubscriber[] = [];
  /** The lazy subscribers declared (`lazy`), by FQN; prepared with the others. */
  private readonly _lazy = new Map<string, LazySubscriber>();
  /** Whether `prepare` ran; a lazy subscriber declared later would never subscribe. */
  private _isPrepared = false;
  /** The subscribers compiled by `prepare` whose connection was not attached, until `prepareLate`. */
  private readonly _unattached: PreparedSubscriber[] = [];

  lazy(entry: LazyEntryLike, options: MqttLazySubscriberOptions): void {
    const host = this._lazyHost(entry);
    const fqn = host.fqn;
    if (options.filters.length === 0) {
      throw new DeveloperError(
        'leyyo.mqtt.no-filters',
        'mqttSubscribers.lazy takes at least a filter',
        {
          subscriber: fqn,
          hint: 'A lazy subscriber is subscribed at start to the filters it declares, before its class is loaded; without one it would receive nothing.',
          fix: `mqttSubscribers.lazy('${fqn}', { filters: ['devices/+/telemetry'] }).`,
        },
      );
    }
    options.filters.forEach((f) => {
      mqttTopic.assertFilter(messagingPolicyTool.nameOf(f));
    });
    if (this._isPrepared) {
      throw new DeveloperError(
        'leyyo.mqtt.lazy-after-start',
        `The lazy subscriber ${fqn} is declared after the subscribers were prepared`,
        {
          subscriber: fqn,
          hint: 'Subscribers subscribe once, when the connections open at bootstrap; a subscriber declared later would never subscribe.',
          fix: `Call mqttSubscribers.lazy('${fqn}', { ... }) where the units are defined, before the application starts.`,
        },
      );
    }
    if (this._lazy.has(fqn)) {
      throw new DeveloperError(
        'leyyo.mqtt.duplicate-subscriber',
        `The lazy subscriber ${fqn} is declared twice`,
        {
          subscriber: fqn,
          hint: 'A lazy subscriber is known by its FQN and declares all its filters at once, so it is declared once.',
          fix: `Declare ${fqn} once with mqttSubscribers.lazy('${fqn}', { ... }), with all its filters.`,
        },
      );
    }
    this._lazy.set(fqn, { options, host, isRecorded: false, compile: {} });
  }

  prepare(options: MqttSubscriberMountOptions = {}): void {
    const {
      container = globalContainer,
      subscribers = container.classesBy(subscriberDef),
      ...given
    } = options;
    const compile = { ...given, container };
    this._isPrepared = true;
    this._unattached.length = 0;
    const entries: PreparedSubscriber[] = [];
    const records = new Map<string, LazyRecord>();
    for (const record of lazyRecords.of('mqtt-subscriber')) {
      if (this._lazy.get(record.fqn)?.isRecorded === false) {
        throw setupError(
          'leyyo.mqtt.duplicate-subscriber',
          `The subscriber ${record.fqn} is marked @Lazy() and declared with mqttSubscribers.lazy as well`,
          {
            subscriber: record.fqn,
            file: record.file,
            hint: 'A subscriber is known by its FQN and subscribes once, so it has one declaration: the record leyyo extract wrote of its @Lazy() class, or mqttSubscribers.lazy.',
            fix: `Keep @Lazy() on the class and remove mqttSubscribers.lazy('${record.fqn}', { ... }), or the other way round.`,
          },
        );
      }
      records.set(record.fqn, record);
    }
    for (const cls of subscribers) {
      const fqn = nameOf(cls);
      const declared = this._lazy.get(fqn);
      if (declared !== undefined && !declared.isRecorded) {
        // A lazy subscriber's class imported before the start (by other code): its declaration is
        // still the lazy one, and the class may declare nothing.
        this._checkLazyClass(cls, fqn);
        continue;
      }
      if (records.delete(fqn)) {
        // A class of `@Lazy()` loaded at start (core warns of it, unless `LEYYO_LAZY=off`) is
        // mounted as an eager one, from its class; its record is only compared with the class.
        this._lazy.delete(fqn);
        lazyRecords.verify(fqn, this._recordDataOf(cls));
      }
      entries.push(this._compile(cls, compile));
    }
    // The classes of `@Lazy()` not loaded: subscribed from their records, importing nothing.
    for (const record of records.values()) {
      this._lazy.set(record.fqn, this._fromRecord(record));
    }
    for (const [fqn, declared] of this._lazy) {
      declared.host.check();
      declared.compile = compile;
      entries.push(this._prepareLazy(fqn, declared));
    }
    // One whose connection is not attached yet waits for it (`prepareLate`, record-39).
    const attached = entries.filter((e) => mqtts.find(e.connection) !== undefined);
    this._unattached.push(...entries.filter((e) => !attached.includes(e)));
    this._prepared = this._register(this._assign(attached));
  }

  prepareLate(mqtt: string): void {
    const late = this._unattached.filter((u) => u.connection === mqtt);
    for (const entry of late) {
      this._unattached.splice(this._unattached.indexOf(entry), 1);
    }
    // `_prepared` is there while one is unattached: `mount` refuses to run with any left.
    this._prepared?.push(...this._register(this._assign(late)));
  }

  unattached(): readonly string[] {
    return [...new Set(this._unattached.map((u) => u.connection))];
  }

  /**
   * Makes each compiled subscriber a user of its attached connection and gives back the ones to
   * subscribe; those of a connection whose listeners are off are held back, logged once per
   * connection.
   */
  private _assign(entries: readonly PreparedSubscriber[]): PreparedSubscriber[] {
    const prepared: PreparedSubscriber[] = [];
    const held = new Map<string, string[]>();
    for (const entry of entries) {
      // The class listens on the connection (`usedBy` of /infra/ready); an inbound user opens it
      // at start.
      const connection = connections.find('mqtt', entry.connection);
      this._checkScope(entry.name, entry.connection);
      if (mqtts.get(entry.connection).$leyyo.isListening()) {
        connection?.use(entry.name, 'inbound');
        prepared.push(entry);
        continue;
      }
      this._checkHeldBack(entry);
      connection?.assertInbound(entry.name);
      connection?.use(entry.name);
      this._held.push(entry);
      held.set(entry.connection, [...(held.get(entry.connection) ?? []), entry.name]);
    }
    for (const [mqtt, names] of held) {
      log.info('subscribers held back until mqttSubscribers.start(...)', {
        mqtt,
        subscribers: names,
      });
    }
    return prepared;
  }

  async mount(options: MqttSubscriberMountOptions = {}): Promise<void> {
    if (this._prepared === undefined) {
      this.prepare(options);
    }
    const [missing] = this._unattached;
    if (missing !== undefined) {
      // As before record-39: a subscriber whose connection is never attached stops the start.
      mqtts.get(missing.connection);
    }
    const prepared = this._prepared ?? [];
    this._prepared = undefined;
    for (const entry of prepared) {
      this._subscriptions.push(...(await this._mountOne(entry)));
    }
  }

  async start(connection?: string): Promise<void> {
    for (const entry of this._held.filter(
      (h) => connection === undefined || h.connection === connection,
    )) {
      this._held.splice(this._held.indexOf(entry), 1);
      connections.find('mqtt', entry.connection)?.use(entry.name, 'inbound');
      this._subscriptions.push(...(await this._mountOne(entry)));
    }
  }

  held(connection?: string): readonly string[] {
    return this._held
      .filter((h) => connection === undefined || h.connection === connection)
      .map((h) => h.name);
  }

  async mountWaiting(connection: string): Promise<void> {
    let failure: { readonly error: unknown } | undefined;
    for (const entry of this._waiting.filter((w) => w.connection === connection)) {
      try {
        const subscription = await this._subscribe(entry);
        this._waiting.splice(this._waiting.indexOf(entry), 1);
        this._subscriptions.push(subscription);
      } catch (e) {
        if (this._isDown(connection, e)) {
          // Down again: the core marks it down and runs this again once it is back.
          throw e;
        }
        if (e instanceof DeveloperError) {
          // A mistake of the setup never heals by trying again: dropped, loudly.
          this._waiting.splice(this._waiting.indexOf(entry), 1);
          entry.registration?.cancel();
          log.error('an MQTT subscriber could not subscribe', e, {
            mqtt: connection,
            subscriber: entry.name,
          });
          continue;
        }
        // Kept waiting with its registration, never dropped: a message of a persistent session
        // still finds its handler, and the core runs this again with backoff.
        log.debug('an MQTT subscriber could not subscribe', e, {
          mqtt: connection,
          subscriber: entry.name,
        });
        failure ??= { error: e };
      }
    }
    if (failure !== undefined) {
      throw failure.error;
    }
  }

  waiting(connection?: string): readonly string[] {
    return [
      ...new Set(
        this._waiting
          .filter((w) => connection === undefined || w.connection === connection)
          .map((w) => w.name),
      ),
    ];
  }

  async stop(): Promise<void> {
    // Registered on their connections, never subscribed: forgotten there too.
    for (const entry of [...this._waiting, ...(this._prepared ?? []).flatMap((p) => p.methods)]) {
      entry.registration?.cancel();
    }
    this._waiting.length = 0;
    this._held.length = 0;
    this._unattached.length = 0;
    this._prepared = undefined;
    const running = this._subscriptions.splice(0);
    await Promise.allSettled(running.map((s) => s.stop()));
  }

  list(): MqttSubscription[] {
    return [...this._subscriptions];
  }

  $testReset(): void {
    this._subscriptions.length = 0;
    this._waiting.length = 0;
    this._held.length = 0;
    this._prepared = undefined;
    this._lazy.clear();
    this._isPrepared = false;
    this._unattached.length = 0;
  }

  /**
   * Refuses a subscriber that takes its messages on a connection of the request scope: it holds its
   * consumer open for the life of the process, a client of that scope lives for one request.
   * @throws {DeveloperError} `leyyo.mqtt.request-inbound`.
   */
  private _checkScope(name: string, connection: string): void {
    const found = mqtts.get(connection);
    if (found.connectionScope !== 'request') {
      return;
    }
    throw new DeveloperError(
      'leyyo.mqtt.request-inbound',
      `The subscriber ${name} takes its messages on ${connection}, which opens a client per request`,
      {
        connection,
        driver: found.tech,
        subscriber: name,
        hint: 'A subscriber holds its consumer open for the life of the process; a connection of the request scope closes its client with each request, so the consumer would close with it.',
        fix: `Mount the subscriber on a connection of the process scope (leave connectionScope out of ${connection}).`,
      },
    );
  }

  /** Whether the error is of an optional connection that is down; its subscribers wait for it then. */
  private _isDown(connection: string, e: unknown): boolean {
    const state = connections.find('mqtt', connection);
    return e instanceof MqttUnavailableError && state !== undefined && !state.isRequired;
  }

  /**
   * Compiles the `@OnTopic` methods of a subscriber class, without subscribing them.
   * @throws {DeveloperError} `leyyo.mqtt.duplicate-filter`, `leyyo.mqtt.not-found`, the checks of
   * `compileHandler`.
   */
  private _compile(cls: AnyClass, compile: CompileOptions): PreparedSubscriber {
    const options = this._classOptions(cls) ?? {};
    const connection = mqtts.nameOf(options.mqtt, compile.container);
    const methods = this._compileMethods(cls, compile);
    return {
      name: cls.name,
      connection,
      methods: methods.map(({ plan, spec }) => {
        const { filters, ...rest } = spec;
        return {
          name: cls.name,
          connection,
          options: { ...rest, filters, handler: (message) => this._handle(plan, message) },
        };
      }),
    };
  }

  /**
   * The subscription of a lazy subscriber from its declaration, importing nothing: its handler
   * loads the class on the first message (once; a failed load fails that message and the next one
   * loads again).
   */
  private _prepareLazy(fqn: string, declared: LazySubscriber): PreparedSubscriber {
    const { host } = declared;
    const { mqtt: name, filters, ...rest } = declared.options;
    const container = declared.compile.container;
    const connection = mqtts.nameOf(name, container);
    const handler = async (message: MqttMessage, signal: AbortSignal): Promise<void> => {
      if (declared.isolated !== undefined) {
        await this._runIsolated(declared.isolated, message, signal);
        return;
      }
      const plans = await host.load(container === undefined ? {} : { container });
      const plan = plans.get(message.filter);
      if (plan === undefined) {
        // Only for a stale record: a filter it subscribed that its class no longer handles. The
        // message fails like any handler failure instead of passing unhandled.
        throw new DeveloperError(
          'leyyo.mqtt.lazy-filters-mismatch',
          `The class of the lazy subscriber ${fqn} handles no ${message.filter}`,
          {
            subscriber: fqn,
            filter: message.filter,
            hint: 'The subscriber subscribed at start to the filters of its record; its class, loaded since, has no @OnTopic method of this one, so leyyo extract was not run after the class changed.',
            fix: 'Run leyyo extract (npm run dev keeps it fresh) and start again.',
          },
        );
      }
      await this._handle(plan, message);
    };
    // A recorded subscriber subscribes each method with its own options, as a decorated class; a
    // declared one each filter, with the declared options (its methods take none).
    const specs = declared.specs ?? filters.map((filter) => ({ ...rest, filters: [filter] }));
    return {
      name: fqn,
      connection,
      methods: specs.map((spec) => ({
        name: fqn,
        connection,
        options: { ...spec, handler },
      })),
    };
  }

  /**
   * The declaration of a lazy subscriber through `lazyHost` of `@leyyo/core`, with the errors of
   * MQTT.
   * @throws {DeveloperError} `leyyo.mqtt.invalid-subscriber` for a malformed FQN.
   */
  private _lazyHost(entry: LazyEntryLike): LazyHost<ReadonlyMap<string, HandlerPlan>> {
    return lazyHost<ReadonlyMap<string, HandlerPlan>>(entry, {
      errors: {
        invalid: (subscriber) =>
          new DeveloperError(
            'leyyo.mqtt.invalid-subscriber',
            `Invalid FQN of a lazy subscriber: ${subscriber}`,
            {
              subscriber,
              hint: 'A lazy subscriber is known by the FQN of its class, the entry of a unit that imports its file; the FQN is a dotted name.',
              fix: "mqttSubscribers.lazy('velo.devices.TelemetrySubscriber', { filters: ['devices/+/telemetry'] }), with @Fqn('velo.devices.TelemetrySubscriber') on the class.",
            },
          ),
        unlisted: (subscriber) =>
          setupError(
            'leyyo.mqtt.lazy-without-unit',
            `The lazy subscriber ${subscriber} is the entry of no unit`,
            {
              subscriber,
              hint: 'A lazy subscriber is imported through the catalog of @leyyo/core, which finds its file by the entry of a unit; no defined unit lists the FQN.',
              fix: `defineUnit('velo.devices.DevicesUnit', { entries: { '${subscriber}': () => import('./telemetry.subscriber.ts') } });\nand check both FQNs for a typo.`,
            },
          ),
        loadFailed: (e, subscriber) =>
          DeveloperError.from(e, `The lazy subscriber ${subscriber} could not be loaded`, {
            $code: 'leyyo.mqtt.lazy-load-failed',
            subscriber,
            hint: 'A lazy subscriber is imported through the entry of its unit when its first message comes; the import failed (a missing module, an error at its top level, a dependency of the unit). The message fails like any handler failure (logged, and acknowledged for QoS 1 and 2), and the next message loads again.',
            fix: `Check the entry of ${subscriber} in its unit: entries: { '${subscriber}': () => import('./telemetry.subscriber.ts') }, and that the module loads on its own.`,
          }),
      },
      prepare: (target, subscriber) => this._compileLazy(target, subscriber),
      onLoaded: (_loaded, loadMs) => {
        log.info('lazy subscriber loaded', { subscriber: lazyFqnOf(entry), loadMs });
      },
    });
  }

  /**
   * Checks that the class the catalog gave for a lazy subscriber is a subscriber for its declared
   * filters, and compiles it.
   * @throws {DeveloperError} `leyyo.mqtt.lazy-not-a-subscriber`, `leyyo.mqtt.lazy-declared-twice`,
   * `leyyo.mqtt.lazy-filters-mismatch`, `leyyo.mqtt.duplicate-filter` and the checks of
   * `compileHandler`.
   */
  private _compileLazy(target: object, fqn: string): ReadonlyMap<string, HandlerPlan> {
    const declared = this._lazy.get(fqn);
    const cls = target as AnyClass;
    if (
      typeof target !== 'function' ||
      !registry.has(cls, subscriberDef) ||
      declared === undefined
    ) {
      throw new DeveloperError(
        'leyyo.mqtt.lazy-not-a-subscriber',
        `The lazy subscriber ${fqn} is not a class of @MqttSubscriber`,
        {
          subscriber: fqn,
          hint: 'The FQN of a lazy subscriber names its subscriber class; the catalog gave a target with that FQN which is no subscriber.',
          fix: `@Fqn('${fqn}')\n@MqttSubscriber()\nexport class TelemetrySubscriber { @OnTopic('devices/+/telemetry') async received(data: TelemetryDto) { ... } }`,
        },
      );
    }
    if (declared.isRecorded) {
      // The class keeps the declaration: compared with its record, a stale one is a warning.
      lazyRecords.verify(fqn, this._recordDataOf(cls));
    } else {
      this._checkLazyClass(cls, fqn);
    }
    const plans = new Map<string, HandlerPlan>();
    for (const { plan, spec } of this._compileMethods(cls, declared.compile)) {
      for (const target of spec.filters) {
        plans.set(messagingPolicyTool.nameOf(target), plan);
      }
    }
    if (declared.isRecorded) {
      return plans;
    }
    const filters = declared.options.filters.map((f) => messagingPolicyTool.nameOf(f));
    const unhandled = filters.filter((f) => !plans.has(f));
    const undeclared = [...plans.keys()].filter((f) => !filters.includes(f));
    if (unhandled.length > 0 || undeclared.length > 0) {
      throw new DeveloperError(
        'leyyo.mqtt.lazy-filters-mismatch',
        `The filters of the lazy subscriber ${fqn} differ from the @OnTopic methods of its class`,
        {
          subscriber: fqn,
          unhandled,
          undeclared,
          hint: 'A lazy subscriber subscribes at start to the filters of mqttSubscribers.lazy, before its class is loaded; each of them needs an @OnTopic method, and a method of another filter would never get a message.',
          fix: `Declare exactly the filters of its @OnTopic methods: mqttSubscribers.lazy('${fqn}', { filters: [...] }).`,
        },
      );
    }
    return plans;
  }

  /**
   * A lazy subscriber from the record of its `@Lazy()` class: the options of its `@MqttSubscriber`
   * and its `@OnTopic` methods, as `leyyo extract` read them and as `@OnTopic` reads its arguments
   * (with the checks of a filter).
   * @throws {DeveloperError} `leyyo.mqtt.no-filters` for a record without a filter, the checks of
   * a filter.
   */
  private _fromRecord(record: LazyRecord): LazySubscriber {
    // The record holds what the decorators were given; the area knows its shape.
    const data = record.data as Partial<LazyHostData>;
    const specs = (data.methods ?? []).map((m) =>
      onTopicDef.resolveOptions(
        onTopicSpecOf(
          ...(m.args as [MessagingTarget | readonly MessagingTarget[], OnTopicOptions?]),
        ),
      ),
    );
    if (specs.length === 0) {
      throw new DeveloperError(
        'leyyo.mqtt.no-filters',
        `The record of the lazy subscriber ${record.fqn} has no filter`,
        {
          subscriber: record.fqn,
          file: record.file,
          hint: 'A lazy subscriber is subscribed at start to the filters of the @OnTopic methods its record lists, before its class is loaded; without one it would receive nothing.',
          fix: 'Give the class an @OnTopic method and run leyyo extract; never edit src/leyyo/gen/lazy.ts by hand.',
        },
      );
    }
    return {
      options: {
        ...(data.options as MqttSubscriberOptions | undefined),
        filters: specs.flatMap((s) => s.filters),
      },
      host: this._lazyHost(record.fqn),
      isRecorded: true,
      specs,
      compile: {},
      // The core registers an isolated record only with its URL.
      ...(record.isolated === true && record.url !== undefined
        ? { isolated: { fqn: record.fqn, url: record.url } }
        : {}),
    };
  }

  /**
   * The declaration of a subscriber class in the shape of its record, so `lazyRecords.verify`
   * compares the two: built by `lazyRecords.hostDataOf`, in the order of `leyyo extract`.
   */
  private _recordDataOf(cls: AnyClass): LazyHostData {
    return lazyRecords.hostDataOf(cls, { host: subscriberDef, method: onTopicDef });
  }

  /**
   * A lazy subscriber's class declares nothing on `@MqttSubscriber` and nothing but filters on
   * `@OnTopic`: the declaration is `mqttSubscribers.lazy` (one source).
   * @throws {DeveloperError} `leyyo.mqtt.lazy-declared-twice`.
   */
  private _checkLazyClass(cls: AnyClass, fqn: string): void {
    const declared = new Set(Object.keys(this._classOptions(cls) ?? {}));
    for (const entry of registry.decoratorsOf(cls, { def: onTopicDef })) {
      Object.keys(entry.options as OnTopicSpec)
        .filter((k) => k !== 'filters')
        .forEach((k) => declared.add(k));
    }
    if (declared.size === 0) {
      return;
    }
    throw new DeveloperError(
      'leyyo.mqtt.lazy-declared-twice',
      `The lazy subscriber ${fqn} declares ${[...declared].join(', ')} on its class too`,
      {
        subscriber: fqn,
        options: [...declared],
        hint: 'A lazy subscriber has one declaration, mqttSubscribers.lazy(entry, options), read at start without importing the class; options on @MqttSubscriber or @OnTopic would be a second source, unknown until it is loaded.',
        fix: `Move the options into mqttSubscribers.lazy('${fqn}', { ... }) and leave @MqttSubscriber() and @OnTopic(filters) on the class without them.`,
      },
    );
  }

  /** The options `@MqttSubscriber` gives a class; `undefined` without any. */
  private _classOptions(cls: AnyClass): MqttSubscriberOptions | undefined {
    const [host] = registry.decoratorsOf(cls, { def: subscriberDef });
    return host?.options as MqttSubscriberOptions | undefined;
  }

  /**
   * Compiles the `@OnTopic` methods of a subscriber class.
   * @throws {DeveloperError} `leyyo.mqtt.duplicate-filter`, the checks of `compileHandler`.
   */
  private _compileMethods(cls: AnyClass, compile: CompileOptions): CompiledMethod[] {
    const owners = new Map<string, string>();
    const methods: CompiledMethod[] = [];
    for (const entry of registry.decoratorsOf(cls, { def: onTopicDef })) {
      const member = entry.member ?? '';
      const spec = entry.options as OnTopicSpec;
      for (const target of spec.filters) {
        const filter = messagingPolicyTool.nameOf(target);
        const other = owners.get(filter);
        if (other !== undefined) {
          throw new DeveloperError(
            'leyyo.mqtt.duplicate-filter',
            `${filter} is handled by both ${cls.name}.${other} and ${cls.name}.${member}`,
            {
              target: cls.name,
              filter,
              targets: [other, member],
              hint: 'A filter has one handler per subscriber class, or each message would run twice.',
              fix: `Keep the filter on one method of ${cls.name}, either ${other} or ${member}; it may branch on the topic of MQTT_MESSAGE.`,
            },
          );
        }
        owners.set(filter, member);
      }
      methods.push({ plan: compileHandler(cls, member, { ...compile, joinScope: true }), spec });
    }
    return methods;
  }

  /**
   * Subscribes the methods of a prepared class; those of an optional connection that is down wait
   * for it. A failure stops what this class subscribed already.
   */
  private async _mountOne(prepared: PreparedSubscriber): Promise<MqttSubscription[]> {
    const mqtt = mqtts.get(prepared.connection);
    const connection = connections.find('mqtt', mqtt.name);
    const subscriptions: MqttSubscription[] = [];
    // Registered before any of them subscribes: the server may send the queue of a persistent
    // session for every filter as soon as the connection is open.
    const methods = this._register([prepared])[0]?.methods ?? [];
    let index = 0;
    try {
      for (const [at, entry] of methods.entries()) {
        index = at;
        // An optional connection that is down: the method subscribes once it is back.
        if (connection !== undefined && !connection.isRequired && !connection.isUp) {
          this._waiting.push(entry);
          continue;
        }
        try {
          subscriptions.push(await this._subscribe(entry));
        } catch (e) {
          if (!this._isDown(mqtt.name, e)) {
            throw e;
          }
          this._waiting.push(entry);
        }
      }
    } catch (e) {
      // The failed method and those after it were registered, never subscribed.
      methods.slice(index).forEach((m) => m.registration?.cancel());
      await Promise.allSettled(subscriptions.map((s) => s.stop()));
      throw e;
    }
    return subscriptions;
  }

  /**
   * Refuses a subscriber held back on a connection with a persistent session: the server sends the
   * session's queue as soon as the connection opens (eager, or on a publish), before `start`
   * registers the subscriber, so the messages would be acknowledged without a handler; holding them
   * unacknowledged instead stops MQTT.js, which reads one packet after the other, for every
   * subscriber of the connection.
   * @throws {DeveloperError} `leyyo.mqtt.persistent-held-back`.
   */
  private _checkHeldBack(entry: PreparedSubscriber): void {
    const found = mqtts.get(entry.connection);
    if (!found.$leyyo.isPersistent()) {
      return;
    }
    throw new DeveloperError(
      'leyyo.mqtt.persistent-held-back',
      `The subscriber ${entry.name} is held back on MQTT ${entry.connection}, which keeps a persistent session`,
      {
        connection: entry.connection,
        driver: found.tech,
        subscriber: entry.name,
        hint: 'The server sends the queue of a persistent session as soon as the connection opens; a held-back subscriber is not there to take it, so its messages would be acknowledged without a handler.',
        fix: 'Use a clean session (MQTT.js: clean: true, MQTT_JS_CLEAN=true, the default; aws-crt: no rejoining sessionBehavior in .native(...)), or start the listeners at start: listeners: true (MQTT_<DRIVER>_LISTENERS=on, MQTT_LISTENERS=on).',
      },
    );
  }

  /**
   * Registers every method of the subscribers on its connection, on this side only; one
   * registered already keeps its registration. A failure forgets what this call registered.
   * @throws {DeveloperError} the checks of `subscribe`.
   */
  private _register(prepared: readonly PreparedSubscriber[]): PreparedSubscriber[] {
    const made: MqttRegistration[] = [];
    try {
      return prepared.map((p) => ({
        ...p,
        methods: p.methods.map((m) => {
          if (m.registration !== undefined) {
            return m;
          }
          const registration = mqtts.get(m.connection).$leyyo.register(m.options);
          made.push(registration);
          return { ...m, registration };
        }),
      }));
    } catch (e) {
      made.forEach((r) => {
        r.cancel();
      });
      throw e;
    }
  }

  /**
   * Subscribes a method on the server through its registration (one is made when it has none); a
   * failure keeps the registration for the caller to keep or cancel.
   */
  private async _subscribe(entry: WaitingSubscriber): Promise<MqttSubscription> {
    if (entry.registration === undefined) {
      return mqtts.get(entry.connection).subscribe(entry.options);
    }
    await entry.registration.subscribe();
    return entry.registration.subscription;
  }

  /**
   * Handles a message of an isolated subscriber in a worker thread of its own (`isolated.run`
   * through the invoker `leyyo.mqtt.message`), in the event context the connection opened, which
   * the worker thread takes over: the handler's signal (its time limit, a stop or a close) aborts
   * it. Its error is revived as its class and thrown, so the connection logs it as for a handler
   * of this thread.
   */
  private async _runIsolated(
    target: IsolatedTarget,
    message: MqttMessage,
    signal: AbortSignal,
  ): Promise<void> {
    // A plain copy: the message crosses as a structured clone.
    const carried: MqttMessage = {
      topic: message.topic,
      filter: message.filter,
      data: message.data,
      dataVersion: message.dataVersion,
      headers: { ...message.headers },
      qos: message.qos,
      isRetained: message.isRetained,
      isDuplicate: message.isDuplicate,
    };
    // Only the timeout ends the call; a stop is told to the worker thread, whose
    // method may finish early, as one that is loaded here (common-t2228).
    const cut = callSignal.signal;
    await isolated.run(target, message.filter, [carried], {
      invoker: MESSAGE_INVOKER,
      ...(cut === undefined ? { signal } : { signal: cut, stopSignal: signal }),
    });
  }

  /**
   * In the worker thread of an isolated subscriber: compiles the `@OnTopic` method of the filter
   * the message matched and handles the message, as the main thread handles a message of a
   * subscriber it loaded.
   * @throws {DeveloperError} `leyyo.mqtt.lazy-not-a-subscriber`, `leyyo.mqtt.lazy-filters-mismatch`;
   * the error of the handler.
   */
  async runIsolated(cls: AnyClass, filter: string, message: MqttMessage): Promise<void> {
    const fqn = nameOf(cls);
    if (!registry.has(cls, subscriberDef)) {
      throw new DeveloperError(
        'leyyo.mqtt.lazy-not-a-subscriber',
        `The isolated subscriber ${fqn} is not a class of @MqttSubscriber`,
        {
          subscriber: fqn,
          hint: 'The record of an isolated subscriber names its class by FQN; the worker thread loaded a class with that FQN which is no subscriber.',
          fix: `@Fqn('${fqn}')\n@Lazy()\n@Isolated()\n@MqttSubscriber()\nexport class TelemetrySubscriber { @OnTopic('devices/+/telemetry') async received(data: TelemetryDto) { ... } }`,
        },
      );
    }
    const entry = registry
      .decoratorsOf(cls, { def: onTopicDef })
      .find((e) =>
        (e.options as OnTopicSpec).filters.some((f) => messagingPolicyTool.nameOf(f) === filter),
      );
    if (entry === undefined) {
      throw new DeveloperError(
        'leyyo.mqtt.lazy-filters-mismatch',
        `The class of the isolated subscriber ${fqn} handles no ${filter}`,
        {
          subscriber: fqn,
          filter,
          hint: 'The subscriber subscribed at start to the filters of its record; its class has no @OnTopic method of this one, so leyyo extract was not run after the class changed.',
          fix: 'Run leyyo extract (npm run dev keeps it fresh) and start again.',
        },
      );
    }
    const plan = compileHandler(cls, entry.member ?? '', { joinScope: true });
    await this._handle(plan, message);
  }

  /** Runs the method; an error result is thrown, so the connection logs it. */
  private async _handle(plan: HandlerPlan, message: MqttMessage): Promise<void> {
    // The plan joins an `mqtt` context forked from the one the connection opened, with its
    // correlation id and messaging fields; the message itself stays in the handler context
    // (ctx.6.2). As an `mqtt` call its writes are checked against the field rules.
    // Read before the plan makes its own context the source: the time limit of the message.
    const cut = callSignal.signal;
    const result = await asl.fork(MQTT_CONTEXT, () =>
      plan.invoke(message.data, (ctx) => {
        if (cut !== undefined) {
          ctx.$leyyo.follow(cut);
        }
        ctx.setLocal(MQTT_MESSAGE, message);
      }),
    );
    if (!result.ok) {
      throw result.error;
    }
  }
}

const mqttSubscribersImpl = new MqttSubscriberPoolImpl();
/** The MQTT subscribers of the process. */
export const mqttSubscribers: MqttSubscriberPool = mqttSubscribersImpl;

// The worker thread of an isolated subscriber imports this package with the class (its
// `@MqttSubscriber`), so the invoker that handles its messages is there.
isolated.$leyyo.defineInvoker(MESSAGE_INVOKER, (cls, filter, args) =>
  mqttSubscribersImpl.runIsolated(cls, filter, args[0] as MqttMessage),
);

// Back to the start in a test: testResets.$testRun() of @leyyo/core.
testResets.register('leyyo.mqtt.subscribers', () => {
  mqttSubscribers.$testReset();
});
