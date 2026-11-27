import {
  asl,
  builtin,
  compileHandler,
  connections,
  container as globalContainer,
  defineEndpoint,
  defineHost,
  DeveloperError,
  logger,
  messagingPolicyTool,
  registry,
  stereotypes,
  token,
  type AnyClass,
  type CompileOptions,
  type HandlerPlan,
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
  readonly cls: AnyClass;
  readonly connection: string;
  readonly options: MqttSubscribeOptions;
}

/** A subscriber class compiled by `prepare`: its methods, subscribed by `mount` or `start`. */
interface PreparedSubscriber {
  readonly cls: AnyClass;
  readonly connection: string;
  readonly methods: readonly WaitingSubscriber[];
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
   * checks of `compileHandler`.
   */
  prepare(options?: MqttSubscriberMountOptions): void;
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

  prepare(options: MqttSubscriberMountOptions = {}): void {
    const {
      container = globalContainer,
      subscribers = container.classesBy(subscriberDef),
      ...given
    } = options;
    const compile = { ...given, container };
    const prepared: PreparedSubscriber[] = [];
    const held = new Map<string, string[]>();
    for (const cls of subscribers) {
      const entry = this._compile(cls, compile);
      // The class listens on the connection (`usedBy` of /infra/ready); an inbound user opens it
      // at start.
      const connection = connections.find('mqtt', entry.connection);
      if (mqtts.get(entry.connection).$leyyo.isListening()) {
        connection?.use(cls.name, 'inbound');
        prepared.push(entry);
        continue;
      }
      connection?.assertInbound(cls.name);
      connection?.use(cls.name);
      this._held.push(entry);
      held.set(entry.connection, [...(held.get(entry.connection) ?? []), cls.name]);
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
      connections.find('mqtt', entry.connection)?.use(entry.cls.name, 'inbound');
      this._subscriptions.push(...(await this._mountOne(entry)));
    }
  }

  held(connection?: string): readonly string[] {
    return this._held
      .filter((h) => connection === undefined || h.connection === connection)
      .map((h) => h.cls.name);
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
          subscriber: entry.cls.name,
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
    const [host] = registry.decoratorsOf(cls, { def: subscriberDef });
    const options = (host?.options as MqttSubscriberOptions | undefined) ?? {};
    const mqtt = mqtts.get(options.mqtt);
    const owners = new Map<string, string>();
    const methods: { plan: HandlerPlan; spec: OnTopicSpec }[] = [];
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
    return {
      cls,
      connection: mqtt.name,
      methods: methods.map(({ plan, spec }) => {
        const { filters, ...rest } = spec;
        return {
          cls,
          connection: mqtt.name,
          options: { ...rest, filters, handler: (message) => this._handle(plan, message) },
        };
      }),
    };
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
