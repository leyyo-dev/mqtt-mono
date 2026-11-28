import { isolated, type MessagingTarget } from '@leyyo/core';
import type { MqttBase, MqttPublishInput } from './base.ts';

/** The name of the MQTT relay (`isolated.relay` of `@leyyo/core`). */
const RELAY_NAME = 'leyyo.mqtt.publish';

/** A publish of an isolated worker, as it crosses to the main thread. */
interface RelayedPublish {
  /** The connection; `main` when left out. */
  readonly mqtt: string | undefined;
  readonly topic: MessagingTarget;
  readonly input: MqttPublishInput;
}

/**
 * The publishes of an isolated worker (common-1463): a worker opens no MQTT connection of its
 * own; each publish goes to the main thread as a message (`isolated.relay` of `@leyyo/core`),
 * which publishes it on its open connection of the same name, in the context of the call (its
 * correlation id and propagated fields go into the user properties there), and answers its error.
 * @internal
 */
export interface MqttRelay {
  /** Whether publishes are relayed: this thread is an isolated worker. */
  readonly isActive: boolean;
  /**
   * Sends a publish to the main thread and waits for it. `json` data crosses as the JSON the
   * connection would send; text and bytes as they are.
   * @throws {BaseError} The error of the publish on the main thread, revived as its class.
   */
  publish(mqtt: string | undefined, topic: MessagingTarget, input: MqttPublishInput): Promise<void>;
  /**
   * Registers the main thread's side, publishing on the connection `find` answers; `MqttHost` does
   * it at bootstrap and removes it at shutdown with the function answered.
   */
  serve(find: (name: string | undefined) => MqttBase): () => void;
}

class MqttRelayImpl implements MqttRelay {
  private _find: ((name: string | undefined) => MqttBase) | undefined;

  get isActive(): boolean {
    return isolated.isWorker;
  }

  async publish(
    mqtt: string | undefined,
    topic: MessagingTarget,
    input: MqttPublishInput,
  ): Promise<void> {
    const data = (input.format ?? 'json') === 'json' ? this._json(input.data) : input.data;
    const call: RelayedPublish = { mqtt, topic, input: { ...input, data } };
    await isolated.relay.call(RELAY_NAME, call);
  }

  serve(find: (name: string | undefined) => MqttBase): () => void {
    this._find = find;
    return isolated.relay.register(RELAY_NAME, this._handle);
  }

  /** The main thread's side: one function, so a second host registers the same handler. */
  private readonly _handle = (payload: unknown): Promise<void> => {
    // The payload is the worker's own `RelayedPublish`.
    const call = payload as RelayedPublish;
    const mqtt = (this._find as (name: string | undefined) => MqttBase)(call.mqtt);
    return mqtt.publish(call.topic, call.input);
  };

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
 * The relay of the MQTT publishes.
 * @internal
 */
export const mqttRelay: MqttRelay = new MqttRelayImpl();
