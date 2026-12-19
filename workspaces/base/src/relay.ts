import { DeveloperError, isolated, type MessagingTarget } from '@leyyo/core';
import type { MqttBase, MqttPublishInput } from './base.ts';

/** The relay name of a publish (`isolated.relay` of `@leyyo/core`). */
const PUBLISH_RELAY = 'leyyo.mqtt.publish';

/** The relay name of a removal of a retained message. */
const CLEAR_RETAINED_RELAY = 'leyyo.mqtt.clear-retained';

/** The members of a connection a relaying stub has; every other one is refused. */
const STUB_MEMBERS = new Set<PropertyKey>(['name', 'publish', 'clearRetained']);

/** A publish of an isolated worker, as it crosses to the main thread. */
interface RelayedPublish {
  /** The connection; `main` when left out. */
  readonly mqtt: string | undefined;
  readonly topic: MessagingTarget;
  readonly input: MqttPublishInput;
}

/** A removal of a retained message by an isolated worker, as it crosses to the main thread. */
interface RelayedClearRetained {
  /** The connection; `main` when left out. */
  readonly mqtt: string | undefined;
  readonly target: MessagingTarget;
}

/**
 * The calls of an isolated worker that go out on the main thread's connections (common-1463,
 * common-1683): a worker opens no MQTT connection of its own; each publish and each removal of a
 * retained message goes to the main thread as a message (`isolated.relay` of `@leyyo/core`), which
 * makes it on its open connection of the same name, in the context of the call (its correlation id
 * and propagated fields go into the user properties there), and answers its error.
 * @internal
 */
export interface MqttRelay {
  /** Whether calls are relayed: this thread is an isolated worker. */
  readonly isActive: boolean;
  /**
   * Sends a publish to the main thread and waits for it. `json` data crosses as the JSON the
   * connection would send; text and bytes as they are.
   * @throws {BaseError} The error of the publish on the main thread, revived as its class.
   */
  publish(mqtt: string | undefined, topic: MessagingTarget, input: MqttPublishInput): Promise<void>;
  /**
   * Sends a removal of the retained message of a topic to the main thread and waits for it.
   * @throws {BaseError} The error of `clearRetained` on the main thread, revived as its class.
   */
  clearRetained(mqtt: string | undefined, target: MessagingTarget): Promise<void>;
  /**
   * The stand-in of a connection that is not attached in this worker (`mqtts.get(name)` there):
   * `publish` and `clearRetained` go to the main thread's connection of the name, every other
   * member is `leyyo.mqtt.isolated-not-relayed`. It opens nothing.
   */
  stubOf(name: string): MqttBase;
  /**
   * Registers the main thread's side of every relayed call, made on the connection `find` answers;
   * `MqttHost` does it at bootstrap and removes it at shutdown with the function answered.
   */
  serve(find: (name: string | undefined) => MqttBase): () => void;
}

class MqttRelayImpl implements MqttRelay {
  private _find: ((name: string | undefined) => MqttBase) | undefined;
  private readonly _stubs = new Map<string, MqttBase>();

  get isActive(): boolean {
    return isolated.isWorker;
  }

  async publish(
    mqtt: string | undefined,
    topic: MessagingTarget,
    input: MqttPublishInput,
  ): Promise<void> {
    const data = (input.format ?? 'json') === 'json' ? this._json(input.data) : input.data;
    // A deadline crosses as epoch milliseconds, read on the main thread as it was given.
    const deadline = input.deadline instanceof Date ? { deadline: input.deadline.getTime() } : {};
    const call: RelayedPublish = { mqtt, topic, input: { ...input, data, ...deadline } };
    await isolated.relay.call(PUBLISH_RELAY, call);
  }

  async clearRetained(mqtt: string | undefined, target: MessagingTarget): Promise<void> {
    const call: RelayedClearRetained = { mqtt, target };
    await isolated.relay.call(CLEAR_RETAINED_RELAY, call);
  }

  stubOf(name: string): MqttBase {
    let stub = this._stubs.get(name);
    if (stub === undefined) {
      stub = this._makeStub(name);
      this._stubs.set(name, stub);
    }
    return stub;
  }

  serve(find: (name: string | undefined) => MqttBase): () => void {
    this._find = find;
    const removes = [
      isolated.relay.register(PUBLISH_RELAY, this._handlePublish),
      isolated.relay.register(CLEAR_RETAINED_RELAY, this._handleClearRetained),
    ];
    return () => {
      removes.forEach((remove) => {
        remove();
      });
    };
  }

  /** The main thread's side of a publish: one function, so a second host registers the same one. */
  private readonly _handlePublish = (payload: unknown): Promise<void> => {
    // The payload is the worker's own `RelayedPublish`.
    const call = payload as RelayedPublish;
    return this._connectionOf(call.mqtt).publish(call.topic, call.input);
  };

  /** The main thread's side of a removal of a retained message. */
  private readonly _handleClearRetained = (payload: unknown): Promise<void> => {
    // The payload is the worker's own `RelayedClearRetained`.
    const call = payload as RelayedClearRetained;
    return this._connectionOf(call.mqtt).clearRetained(call.target);
  };

  /** The main thread's connection of the name; `serve` ran before any handler is called. */
  private _connectionOf(name: string | undefined): MqttBase {
    return (this._find as (name: string | undefined) => MqttBase)(name);
  }

  /**
   * A stand-in of the connection of the name: a proxy whose relayed members go to the main
   * thread and whose other members are refused, so a call that cannot be relayed never passes
   * silently. `then` and symbols read `undefined`, so it is no thenable and prints as an object.
   */
  private _makeStub(name: string): MqttBase {
    const relayed = {
      name,
      publish: (topic: MessagingTarget, input: MqttPublishInput): Promise<void> =>
        this.publish(name, topic, input),
      clearRetained: (target: MessagingTarget): Promise<void> => this.clearRetained(name, target),
    };
    // The stub answers only the members of `STUB_MEMBERS`; the rest throw on access.
    return new Proxy(relayed, {
      get: (target, key) => {
        if (STUB_MEMBERS.has(key)) {
          return target[key as keyof typeof target];
        }
        if (typeof key === 'symbol' || key === 'then' || key === 'toJSON') {
          return undefined;
        }
        throw new DeveloperError(
          'leyyo.mqtt.isolated-not-relayed',
          `${key} of MQTT ${name} is not relayed from an isolated worker`,
          {
            connection: name,
            member: key,
            hint: 'An isolated worker opens no MQTT connection: a connection it does not attach is a stand-in whose publish and clearRetained go to the main thread; nothing else of a connection crosses.',
            fix: `Keep publish and clearRetained in the worker (or an @MqttPublisher), and make the other calls of ${name} on the main thread.`,
          },
        );
      },
    }) as unknown as MqttBase;
  }

  /** The data as the JSON the connection writes, parsed again: what crosses is what would be sent. */
  private _json(data: unknown): unknown {
    // JSON has no text for these (the connection would send none either); the rest round-trips.
    if (data === undefined || typeof data === 'function' || typeof data === 'symbol') {
      return undefined;
    }
    return JSON.parse(JSON.stringify(data)) as unknown;
  }
}

/**
 * The relay of the MQTT calls of isolated workers.
 * @internal
 */
export const mqttRelay: MqttRelay = new MqttRelayImpl();
