import {
  builtin,
  compileHandler,
  defineEndpoint,
  defineHost,
  DeveloperError,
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
import type { MqttMessage, MqttQos, MqttSubscription } from './base.ts';
import type { MqttFormat } from './mqtt-format.ts';
import { mqtts } from './pool.ts';
import { mqttTopic } from './topic.ts';
import { FQN } from './fqn.ts';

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

const subscriberDef = builtin(FQN.of('MqttSubscriber'), () =>
  defineHost<MqttSubscriberOptions | undefined>({
    fqn: FQN.of('MqttSubscriber'),
    context: 'event',
    stereotype: 'mqtt-subscriber',
  }),
);

const onTopicDef = builtin(FQN.of('OnTopic'), () =>
  defineEndpoint<OnTopicSpec>({
    fqn: FQN.of('OnTopic'),
    context: 'event',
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
  /** The subscriber classes; every `@MqttSubscriber` class by default. */
  readonly subscribers?: readonly AnyClass[];
}

/** The MQTT subscribers of the process: subscribed once, after the connections are open. */
export interface MqttSubscriberPool {
  /**
   * Compiles the subscriber methods and subscribes each with its filters. `MqttHost` calls it at
   * bootstrap.
   * @throws {DeveloperError} `leyyo.mqtt.duplicate-filter`, `leyyo.mqtt.not-found`, the checks of
   * `subscribe` and of `compileHandler`.
   */
  mount(options?: MqttSubscriberMountOptions): Promise<void>;
  /** Stops every subscription; `MqttHost` calls it at shutdown, before the connections close. */
  stop(): Promise<void>;
  /** The running subscriptions, one per `@OnTopic` method. */
  list(): MqttSubscription[];
  /** Only for tests: forgets the subscriptions without stopping them. */
  $testReset(): void;
}

class MqttSubscriberPoolImpl implements MqttSubscriberPool {
  private readonly _subscriptions: MqttSubscription[] = [];

  async mount(options: MqttSubscriberMountOptions = {}): Promise<void> {
    const { subscribers = registry.classesBy(subscriberDef), ...compile } = options;
    for (const cls of subscribers) {
      this._subscriptions.push(...(await this._subscribe(cls, compile)));
    }
  }

  async stop(): Promise<void> {
    const running = this._subscriptions.splice(0);
    await Promise.allSettled(running.map((s) => s.stop()));
  }

  list(): MqttSubscription[] {
    return [...this._subscriptions];
  }

  $testReset(): void {
    this._subscriptions.length = 0;
  }

  private async _subscribe(cls: AnyClass, compile: CompileOptions): Promise<MqttSubscription[]> {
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
    const subscriptions: MqttSubscription[] = [];
    try {
      for (const { plan, spec } of methods) {
        const { filters, ...rest } = spec;
        subscriptions.push(
          await mqtt.subscribe({
            ...rest,
            filters,
            handler: (message) => this._handle(plan, message),
          }),
        );
      }
    } catch (e) {
      await Promise.allSettled(subscriptions.map((s) => s.stop()));
      throw e;
    }
    return subscriptions;
  }

  /** Runs the method; an error result is thrown, so the connection logs it. */
  private async _handle(plan: HandlerPlan, message: MqttMessage): Promise<void> {
    // The plan joins the event context the connection opened, with its correlation id and
    // messaging fields; the message itself stays in the handler context (ctx.6.2).
    const result = await plan.invoke(message.data, (ctx) => {
      ctx.setLocal(MQTT_MESSAGE, message);
    });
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
