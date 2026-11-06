import {
  builtin,
  defineEndpoint,
  defineHost,
  DeveloperError,
  parseInput,
  registry,
  stereotypes,
  type AnyClass,
  type IoOptions,
  type UniversalDecorator,
} from '@leyyo/core';
import type { MqttQos } from './mqtt.ts';
import type { MqttFormat } from './mqtt-format.ts';
import { mqtts } from './pool.ts';
import { mqttTopic } from './topic.ts';
import { FQN } from './fqn.ts';

/** Options of `@MqttPublisher`. */
export interface MqttPublisherOptions {
  /** The MQTT connection it publishes to; `default` when left out. */
  readonly mqtt?: string;
}

/** Options of `@Publish`. */
export interface PublishSpecOptions {
  /** 1 by default. */
  readonly qos?: MqttQos;
  /** Whether the broker keeps the last message for new subscribers; false by default. */
  readonly retain?: boolean;
  /** How the payload is written; `json` by default. */
  readonly format?: MqttFormat;
  /** The version of the payload's shape; 1 by default. */
  readonly dataVersion?: number;
}

/** What `@Publish` keeps. */
interface PublishSpec extends PublishSpecOptions {
  /** The topic, with `{name}` segments filled from the params of the call. */
  readonly topic: string;
}

/** What a caller of a publisher method may add to a message. */
export interface PublishOptions {
  /** The values of the `{name}` segments of the topic: `{ deviceId: 'ab12' }`. */
  readonly params?: Readonly<Record<string, string | number>>;
  /** Own headers, as MQTT 5 user properties; the names of `RESERVED_HEADERS` are written by the connection. */
  readonly headers?: Readonly<Record<string, string>>;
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

const publishDef = builtin(FQN.of('Publish'), () =>
  defineEndpoint<PublishSpec>({
    fqn: FQN.of('Publish'),
    context: 'event-publisher',
    validate: ({ topic, dataVersion }) => {
      mqttTopic.assertTopic(topic);
      if (dataVersion !== undefined && (!Number.isSafeInteger(dataVersion) || dataVersion < 1)) {
        throw new DeveloperError(
          'leyyo.mqtt.invalid-data-version',
          'A data version is a positive integer',
          { dataVersion },
        );
      }
    },
  }),
);

/**
 * Makes the `@Publish` methods of a class publish their data to MQTT topics: the data goes through
 * `@Input` first. The class is injectable.
 * ```ts
 * @MqttPublisher()
 * export class CommandPublisher {
 *   @Publish('devices/{deviceId}/commands', { qos: 1 })
 *   @Input(CommandDto)
 *   send(data: CommandDto, options: PublishOptions): Promise<void> {
 *     return published(data, options);
 *   }
 * }
 * ```
 */
export const MqttPublisher = publisherDef.factory(
  (options?: MqttPublisherOptions): UniversalDecorator =>
    (value, context) => {
      publisherDef.decorate(options)(value, context);
      context.addInitializer(function (this: unknown) {
        install(this as AnyClass, options ?? {});
      });
    },
);

/**
 * A method of an `@MqttPublisher` that publishes its first argument to the topic; the second
 * argument takes the params of the topic and the headers (`PublishOptions`). Its body is replaced;
 * write `return published(data, options)`.
 */
export const Publish = publishDef.factory((topic: string, options: PublishSpecOptions = {}) =>
  publishDef.decorate({ ...options, topic }),
);

/**
 * The body of a `@Publish` method, replaced by `@MqttPublisher`; it takes the method's arguments,
 * so none of them is unused.
 * @throws {DeveloperError} `leyyo.mqtt.not-a-publisher` when it runs: the class has no `@MqttPublisher`.
 */
export function published(...call: unknown[]): Promise<void> {
  throw new DeveloperError(
    'leyyo.mqtt.not-a-publisher',
    'A @Publish method runs only in an @MqttPublisher class',
    { args: call.length },
  );
}

/**
 * Writes the publishing method of every `@Publish` member.
 * @throws {DeveloperError} `leyyo.mqtt.no-publish` when the class has none.
 */
function install(cls: AnyClass, options: MqttPublisherOptions): void {
  const entries = registry.decoratorsOf(cls, { def: publishDef });
  if (entries.length === 0) {
    throw new DeveloperError(
      'leyyo.mqtt.no-publish',
      `@MqttPublisher ${cls.name} has no @Publish methods`,
      { target: cls.name },
    );
  }
  const inputDef = registry.find('leyyo.core.Input');
  const proto = cls.prototype as Record<string, unknown>;
  for (const entry of entries) {
    const member = entry.member ?? '';
    const { topic, ...spec } = entry.options as PublishSpec;
    const [input] =
      inputDef === undefined ? [] : registry.decoratorsOf(cls, { def: inputDef, member });
    const type = (input?.options as IoOptions | undefined)?.type;
    Object.defineProperty(proto, member, {
      value: async (data: unknown, call: PublishOptions = {}): Promise<void> => {
        await mqtts.get(options.mqtt).publish(mqttTopic.fill(topic, call.params), {
          ...spec,
          data: type === undefined ? data : parseInput(data, type),
          ...(call.headers === undefined ? {} : { headers: call.headers }),
        });
      },
      writable: true,
      configurable: true,
    });
  }
}
