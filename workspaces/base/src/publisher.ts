import {
  builtin,
  connections,
  container as globalContainer,
  defineEndpoint,
  defineHost,
  DeveloperError,
  messagingPolicyTool,
  parseInput,
  registry,
  stereotypes,
  type AnyClass,
  type Container,
  type IoOptions,
  type MessagingTarget,
  type UniversalDecorator,
  typeRecords,
} from '@leyyo/core';
import type { MqttPublishInput, MqttQos } from './base.ts';
import type { MqttFormat } from './mqtt-format.ts';
import { mqtts, type MqttRef } from './pool.ts';
import { mqttRelay } from './relay.ts';
import { mqttTopic } from './topic.ts';
import { FQN } from './leyyo/namespace.ts';

/** Options of `@MqttPublisher`. */
export interface MqttPublisherOptions {
  /**
   * The MQTT connection it publishes to: its name, a DI token or the connection (`prv.6.3`);
   * `main` when left out.
   */
  readonly mqtt?: MqttRef;
}

/** Options of `@PublishTopic`. */
export interface PublishTopicSpecOptions {
  /** 1 by default. */
  readonly qos?: MqttQos;
  /** Whether the broker keeps the last message for new subscribers; false by default. */
  readonly retain?: boolean;
  /** How the payload is written; `json` by default. */
  readonly format?: MqttFormat;
  /** The version of the payload's shape; 1 by default. */
  readonly dataVersion?: number;
}

/** What `@PublishTopic` keeps. */
interface PublishTopicSpec extends PublishTopicSpecOptions {
  /** The topic, with `{name}` segments filled from the params of the call, or its policy. */
  readonly topic: MessagingTarget;
}

/** What a caller of a publisher method may add to a message. */
export interface PublishTopicOptions {
  /** The values of the `{name}` segments of the topic: `{ deviceId: 'ab12' }`. */
  readonly params?: Readonly<Record<string, string | number>>;
  /** Own headers, as MQTT 5 user properties; the names of `RESERVED_HEADERS` are written by the connection. */
  readonly headers?: Readonly<Record<string, string>>;
  /**
   * The time after which the message is not handled anymore (`deadline` of `MqttPublishInput`): a
   * `Date` or epoch milliseconds, for this message only.
   */
  readonly deadline?: Date | number;
}

declare module '@leyyo/core' {
  interface StereotypeMap {
    'mqtt-publisher': true;
  }
}

// The registry is global and tests load the package again, so it is defined once.
if (!stereotypes.has('mqtt-publisher')) {
  stereotypes.define('mqtt-publisher', {
    description: 'A class that publishes messages to MQTT topics',
    suffix: 'publisher',
    overrides: ['service', 'host'],
  });
}

const publisherDef = builtin(FQN.of('MqttPublisher'), () =>
  defineHost<MqttPublisherOptions | undefined>({
    fqn: FQN.of('MqttPublisher'),
    context: 'event-publisher',
    stereotype: 'mqtt-publisher',
  }),
);

const publishTopicDef = builtin(FQN.of('PublishTopic'), () =>
  defineEndpoint<PublishTopicSpec>({
    fqn: FQN.of('PublishTopic'),
    context: 'event-publisher',
    validate: ({ topic, dataVersion }) => {
      mqttTopic.assertTopic(messagingPolicyTool.nameOf(topic));
      if (dataVersion !== undefined && (!Number.isSafeInteger(dataVersion) || dataVersion < 1)) {
        throw new DeveloperError(
          'leyyo.mqtt.invalid-data-version',
          `The data version ${String(dataVersion)} of @PublishTopic must be a positive integer`,
          {
            dataVersion,
            hint: 'Subscribers pick the shape of a payload by its data version; it starts at 1 and grows with each breaking change.',
            fix: "Give a whole number from 1: @PublishTopic('devices/{deviceId}/commands', { dataVersion: 2 }), or leave it out for 1.",
          },
        );
      }
    },
  }),
);

/**
 * Makes the `@PublishTopic` methods of a class publish their data to MQTT topics: the data goes through
 * `@Input` first. The class is injectable.
 * ```ts
 * @MqttPublisher()
 * export class CommandPublisher {
 *   @PublishTopic('devices/{deviceId}/commands', { qos: 1 })
 *   @Input(CommandDto)
 *   send(data: CommandDto, options: PublishTopicOptions): Promise<void> {
 *     return publishedTopic(data, options);
 *   }
 * }
 * ```
 */
export const MqttPublisher = publisherDef.factory(
  (options?: MqttPublisherOptions): UniversalDecorator<'class'> =>
    (value, context) => {
      publisherDef.decorate(options)(value, context);
      context.addInitializer(function (this: unknown) {
        install(this as AnyClass, options ?? {});
      });
    },
);

/**
 * A method of an `@MqttPublisher` that publishes its first argument to the topic; the second
 * argument takes the params of the topic and the headers (`PublishTopicOptions`). Its body is replaced;
 * write `return publishedTopic(data, options)`. The topic may be given by its policy
 * (`MessagingPolicy` of `@leyyo/core`, its `target` the template): `@PublishTopic(DeviceCommands)`;
 * the publisher is declared at bootstrap, and a service outside the policy's writers is refused then.
 */
export const PublishTopic = publishTopicDef.factory(
  (topic: MessagingTarget, options: PublishTopicSpecOptions = {}) =>
    publishTopicDef.decorate({ ...options, topic }),
);

/** The MQTT publishers of the process. */
export interface MqttPublisherPool {
  /**
   * Declares the topic (template) of every `@PublishTopic` method to its connection, so the
   * central application learns of the publishers at start. `MqttHost` calls it at bootstrap, after
   * the connections open.
   * Only the `@MqttPublisher` classes of `container` (the global one by default) are declared, so an
   * application with its own `classes` declares only its own.
   * With `mqtt`, only the publishers of the connection of that name are declared: the host
   * declares connection by connection, those of a connection attached after its bootstrap hook as
   * it is attached (record-39).
   * @throws {DeveloperError} `leyyo.mqtt.not-found`, `leyyo.core.messaging.not-allowed`.
   */
  declare(container?: Container, mqtt?: string): void;
  /**
   * The names of the connections the `@MqttPublisher` classes of `container` (the global one by
   * default) publish to (`main` without one), attached or not, each once.
   */
  connections(container?: Container): readonly string[];
}

class MqttPublisherPoolImpl implements MqttPublisherPool {
  declare(container: Container = globalContainer, only?: string): void {
    for (const cls of container.classesBy(publisherDef)) {
      if (only !== undefined && this._connectionOf(cls, container) !== only) {
        continue;
      }
      const [host] = registry.decoratorsOf(cls, { def: publisherDef });
      const mqtt = mqtts.of((host?.options as MqttPublisherOptions | undefined)?.mqtt, container);
      // The class publishes to the connection (`usedBy` of /infra/ready).
      connections.find('mqtt', mqtt.name)?.use(cls.name);
      for (const entry of registry.decoratorsOf(cls, { def: publishTopicDef })) {
        mqtt.declare((entry.options as PublishTopicSpec).topic);
      }
    }
  }

  connections(container: Container = globalContainer): readonly string[] {
    return [
      ...new Set(
        container.classesBy(publisherDef).map((cls) => this._connectionOf(cls, container)),
      ),
    ];
  }

  /** The name of the connection a `@MqttPublisher` class publishes to; `main` without one. */
  private _connectionOf(cls: AnyClass, container: Container): string {
    const [host] = registry.decoratorsOf(cls, { def: publisherDef });
    return mqtts.nameOf((host?.options as MqttPublisherOptions | undefined)?.mqtt, container);
  }
}

/** The MQTT publishers of the process. */
export const mqttPublishers: MqttPublisherPool = new MqttPublisherPoolImpl();

/**
 * The body of a `@PublishTopic` method, replaced by `@MqttPublisher`; it takes the method's arguments,
 * so none of them is unused.
 * @throws {DeveloperError} `leyyo.mqtt.not-a-publisher` when it runs: the class has no `@MqttPublisher`.
 */
export function publishedTopic(...call: unknown[]): Promise<void> {
  throw new DeveloperError(
    'leyyo.mqtt.not-a-publisher',
    'A @PublishTopic method runs only in an @MqttPublisher class',
    {
      args: call.length,
      hint: '@MqttPublisher replaces the body of each @PublishTopic method; without it publishedTopic(...) runs as written.',
      fix: 'Put @MqttPublisher() on the class: @MqttPublisher() export class CommandPublisher { @PublishTopic(...) send(...) { ... } }',
    },
  );
}

/**
 * Writes the publishing method of every `@PublishTopic` member.
 * @throws {DeveloperError} `leyyo.mqtt.no-publish-topic` when the class has none.
 */
function install(cls: AnyClass, options: MqttPublisherOptions): void {
  const entries = registry.decoratorsOf(cls, { def: publishTopicDef });
  if (entries.length === 0) {
    throw new DeveloperError(
      'leyyo.mqtt.no-publish-topic',
      `@MqttPublisher ${cls.name} has no @PublishTopic methods`,
      {
        target: cls.name,
        hint: 'An @MqttPublisher exists to publish through its @PublishTopic methods; one without them is a mistake.',
        fix: `Add a method: @PublishTopic('devices/{deviceId}/commands') send(data, options) { return publishedTopic(data, options); }\nor remove @MqttPublisher from ${cls.name}.`,
      },
    );
  }
  const inputDef = registry.find('leyyo.core.Input');
  const proto = cls.prototype as Record<string, unknown>;
  for (const entry of entries) {
    const member = entry.member ?? '';
    const { topic, ...spec } = entry.options as PublishTopicSpec;
    const template = messagingPolicyTool.nameOf(topic);
    const [input] =
      inputDef === undefined ? [] : registry.decoratorsOf(cls, { def: inputDef, member });
    const given = (input?.options as IoOptions | undefined)?.type;
    // Without @Input the data is checked against the method's recorded input (types.json of
    // leyyo extract), as the receiver of the same type checks it; the record is read at the first send.
    let recorded: string | undefined | null = null;
    const checked = (data: unknown): unknown => {
      if (given === undefined && recorded === null) {
        const input = typeRecords.signatureOf(cls, member)?.input;
        recorded = input === 'void' || input === 'undefined' ? undefined : input;
      }
      const type = given ?? recorded ?? undefined;
      return type === undefined ? data : parseInput(data, type);
    };
    Object.defineProperty(proto, member, {
      value: async (data: unknown, call: PublishTopicOptions = {}): Promise<void> => {
        const filled = mqttTopic.fill(template, call.params);
        const input: MqttPublishInput = {
          ...spec,
          template: topic,
          data: checked(data),
          ...(call.headers === undefined ? {} : { headers: call.headers }),
          ...(call.deadline === undefined ? {} : { deadline: call.deadline }),
        };
        // An isolated worker has no connection of its own: the main thread publishes (common-1463).
        if (mqttRelay.isActive) {
          // The worker names the connection; a token or an object of it is read there.
          const ref = options.mqtt;
          await mqttRelay.publish(
            ref === undefined || typeof ref === 'string' ? ref : mqtts.of(ref).name,
            filled,
            input,
          );
          return;
        }
        await mqtts.of(options.mqtt).publish(filled, input);
      },
      writable: true,
      configurable: true,
    });
  }
}
