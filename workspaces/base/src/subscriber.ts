import {
  asl,
  builtin,
  compileHandler,
  connections,
  container as globalContainer,
  defineEndpoint,
  defineHost,
  DeveloperError,
  lazyFqnOf,
  lazyHost,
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
  type MessagingTarget,
  testResets,
} from '@leyyo/core';
import type { MqttMessage, MqttQos, MqttSubscribeOptions, MqttSubscription } from './base.ts';
import { MqttUnavailableError } from './errors/mqtt-unavailable.error.ts';
import type { MqttFormat } from './mqtt-format.ts';
import { mqtts } from './pool.ts';
import { mqttTopic } from './topic.ts';
import { FQN } from './namespace.ts';

const log = logger.named('leyyo.mqtt.MqttSubscriberPool');

/** A subscriber method of an optional connection that is down, subscribed once it is back. */
interface WaitingSubscriber {
  /** The class name of a decorated subscriber, the FQN of a lazy one. */
  readonly name: string;
  readonly connection: string;
  readonly options: MqttSubscribeOptions;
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

/** A subscriber declared with `mqttSubscribers.lazy`, its class loaded on its first message. */
interface LazySubscriber {
  readonly options: MqttLazySubscriberOptions;
  /** What the loaded class runs: the plan of each declared filter. */
  readonly host: LazyHost<ReadonlyMap<string, HandlerPlan>>;
  /** The compile options of `prepare`, which the load of the class uses. */
  compile: CompileOptions;
}

/** Options of `@MqttSubscriber`; they hold for every topic of the class. */
export interface MqttSubscriberOptions {
  /** The MQTT connection it listens on; `main` when left out. */
  readonly mqtt?: string;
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
 * They make one subscription.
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

/**
 * A method of an `@MqttSubscriber` that handles the messages of filters (`devices/+/telemetry`,
 * `alerts/#`). The data goes through `@Input` first; data that does not pass it is logged and
 * dropped. A filter may be given by its policy (`MessagingPolicy` of `@leyyo/core`, its `target`
 * the filter): `@OnTopic(DeviceTelemetry)`; a service outside its readers is refused at bootstrap.
 */
export const OnTopic = onTopicDef.factory(
  (filters: MessagingTarget | readonly MessagingTarget[], options: OnTopicOptions = {}) =>
    onTopicDef.decorate({
      ...options,
      filters: Array.isArray(filters)
        ? [...(filters as readonly MessagingTarget[])]
        : [filters as MessagingTarget],
    }),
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
   * instead, logged once at `info`, until `start`. `MqttHost` calls it at bootstrap.
   * @throws {DeveloperError} `leyyo.mqtt.duplicate-filter`, `leyyo.mqtt.not-found`,
   * `leyyo.core.connections.inbound-on-outbound` for a subscriber of an outbound driver, and the
   * checks of `compileHandler`; for a lazy subscriber `leyyo.mqtt.lazy-without-unit` when no unit
   * lists its FQN, and `leyyo.mqtt.lazy-declared-twice` for its class imported before the start
   * with options on `@MqttSubscriber` or `@OnTopic`.
   */
  prepare(options?: MqttSubscriberMountOptions): void;
  /**
   * Declares a lazy subscriber: a subscriber known by the FQN of its class (or its `lazyEntry`
   * handle), subscribed at start like any subscriber (an inbound user of its connection), while its
   * file is imported only when its first message comes. The FQN is an entry of a unit
   * (`defineUnit` of `@leyyo/core`), loaded through the catalog into the application's container;
   * the class has `@Fqn(fqn)`, `@MqttSubscriber()` without options and `@OnTopic` methods without
   * options that name exactly the declared filters. The filters make one subscription with these
   * options. A load that fails fails that message like any handler failure: it is logged and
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
   * @throws {DeveloperError} the checks of `prepare` and of `subscribe`.
   */
  mount(options?: MqttSubscriberMountOptions): Promise<void>;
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
   * Subscribes the subscribers of an optional connection that was down when they were mounted;
   * `MqttHost` calls it once the connection is back. A subscriber whose connection is still down
   * keeps waiting.
   */
  mountWaiting(connection: string): Promise<void>;
  /** Stops every subscription; `MqttHost` calls it at shutdown, before the connections close. */
  stop(): Promise<void>;
  /** The running subscriptions, one per `@OnTopic` method. */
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
          hint: 'A lazy subscriber is known by its FQN and has one subscription, so it is declared once.',
          fix: `Declare ${fqn} once with mqttSubscribers.lazy('${fqn}', { ... }), with all its filters.`,
        },
      );
    }
    this._lazy.set(fqn, { options, host, compile: {} });
  }

  prepare(options: MqttSubscriberMountOptions = {}): void {
    const {
      container = globalContainer,
      subscribers = container.classesBy(subscriberDef),
      ...given
    } = options;
    const compile = { ...given, container };
    this._isPrepared = true;
    const entries: PreparedSubscriber[] = [];
    for (const cls of subscribers) {
      const fqn = nameOf(cls);
      if (this._lazy.has(fqn)) {
        // A lazy subscriber's class imported before the start (by other code): its declaration is
        // still the lazy one, and the class may declare nothing.
        this._checkLazyClass(cls, fqn);
        continue;
      }
      entries.push(this._compile(cls, compile));
    }
    for (const [fqn, declared] of this._lazy) {
      declared.host.check();
      declared.compile = compile;
      entries.push(this._prepareLazy(fqn, declared));
    }
    const prepared: PreparedSubscriber[] = [];
    const held = new Map<string, string[]>();
    for (const entry of entries) {
      // The class listens on the connection (`usedBy` of /infra/ready); an inbound user opens it
      // at start.
      const connection = connections.find('mqtt', entry.connection);
      if (mqtts.get(entry.connection).$leyyo.isListening()) {
        connection?.use(entry.name, 'inbound');
        prepared.push(entry);
        continue;
      }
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
    this._prepared = prepared;
  }

  async mount(options: MqttSubscriberMountOptions = {}): Promise<void> {
    if (this._prepared === undefined) {
      this.prepare(options);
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
    for (const entry of this._waiting.filter((w) => w.connection === connection)) {
      try {
        const subscription = await mqtts.get(connection).subscribe(entry.options);
        this._waiting.splice(this._waiting.indexOf(entry), 1);
        this._subscriptions.push(subscription);
      } catch (e) {
        if (this._isDown(connection, e)) {
          // Down again: the connection is tried again in the background and comes back here.
          return;
        }
        this._waiting.splice(this._waiting.indexOf(entry), 1);
        log.error('an MQTT subscriber could not subscribe', e, {
          mqtt: connection,
          subscriber: entry.name,
        });
      }
    }
  }

  async stop(): Promise<void> {
    this._waiting.length = 0;
    this._held.length = 0;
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
    const mqtt = mqtts.get(options.mqtt);
    const methods = this._compileMethods(cls, compile);
    return {
      name: cls.name,
      connection: mqtt.name,
      methods: methods.map(({ plan, spec }) => {
        const { filters, ...rest } = spec;
        return {
          name: cls.name,
          connection: mqtt.name,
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
    const mqtt = mqtts.get(name);
    const container = declared.compile.container;
    return {
      name: fqn,
      connection: mqtt.name,
      methods: [
        {
          name: fqn,
          connection: mqtt.name,
          options: {
            ...rest,
            filters,
            handler: async (message) => {
              const plans = await host.load(container === undefined ? {} : { container });
              const plan = plans.get(message.filter);
              if (plan !== undefined) {
                await this._handle(plan, message);
              }
            },
          },
        },
      ],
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
    this._checkLazyClass(cls, fqn);
    const plans = new Map<string, HandlerPlan>();
    for (const { plan, spec } of this._compileMethods(cls, declared.compile)) {
      for (const target of spec.filters) {
        plans.set(messagingPolicyTool.nameOf(target), plan);
      }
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
    try {
      for (const entry of prepared.methods) {
        // An optional connection that is down: the method subscribes once it is back.
        if (connection !== undefined && !connection.isRequired && !connection.isUp) {
          this._waiting.push(entry);
          continue;
        }
        try {
          subscriptions.push(await mqtt.subscribe(entry.options));
        } catch (e) {
          if (!this._isDown(mqtt.name, e)) {
            throw e;
          }
          this._waiting.push(entry);
        }
      }
    } catch (e) {
      await Promise.allSettled(subscriptions.map((s) => s.stop()));
      throw e;
    }
    return subscriptions;
  }

  /** Runs the method; an error result is thrown, so the connection logs it. */
  private async _handle(plan: HandlerPlan, message: MqttMessage): Promise<void> {
    // The plan joins an `mqtt` context forked from the one the connection opened, with its
    // correlation id and messaging fields; the message itself stays in the handler context
    // (ctx.6.2). As an `mqtt` call its writes are checked against the field rules.
    const result = await asl.fork(MQTT_CONTEXT, () =>
      plan.invoke(message.data, (ctx) => {
        ctx.setLocal(MQTT_MESSAGE, message);
      }),
    );
    if (!result.ok) {
      throw result.error;
    }
  }
}

/** The MQTT subscribers of the process. */
export const mqttSubscribers: MqttSubscriberPool = new MqttSubscriberPoolImpl();

// Back to the start in a test: testResets.$testRun() of @leyyo/core.
testResets.register('leyyo.mqtt.subscribers', () => {
  mqttSubscribers.$testReset();
});
