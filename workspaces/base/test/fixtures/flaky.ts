// A memory MQTT connection that can fail to open, for the tests of this package.
import {
  type MqttErrorClass,
  MqttQuotaError,
  MqttSetup,
  MqttTimeoutError,
  type MqttWireOutgoing,
} from '@leyyo/mqtt';
import { MqttMemory, type MqttMemoryOptions } from '@leyyo/mqtt/testing';

/** A memory MQTT connection whose open fails while `failOpen` is set. */
export class FlakyMqtt extends MqttMemory {
  failOpen: Error | undefined;

  /** The setup of a flaky connection. */
  static flaky(name?: string): MqttSetup<FlakyMqtt, MqttMemoryOptions> {
    return new MqttSetup<FlakyMqtt, MqttMemoryOptions>(
      name,
      (settings, n, _library, hooks) => new FlakyMqtt(n, settings, hooks),
      undefined,
    );
  }

  protected override open(): Promise<void> {
    return this.failOpen === undefined ? super.open() : Promise.reject(this.failOpen);
  }
}

/** A memory MQTT connection whose publishes and pings fail with `failSend`, mapped by `code`. */
export class RefusingMqtt extends MqttMemory {
  failSend: Error | undefined;

  /** The setup of a refusing connection. */
  static refusing(name?: string): MqttSetup<RefusingMqtt, MqttMemoryOptions> {
    return new MqttSetup<RefusingMqtt, MqttMemoryOptions>(
      name,
      (settings, n, _library, hooks) => new RefusingMqtt(n, settings, hooks),
      undefined,
    );
  }

  protected override send(topic: string, message: MqttWireOutgoing): Promise<void> {
    return this.failSend === undefined ? super.send(topic, message) : Promise.reject(this.failSend);
  }

  protected override sendPing(): Promise<void> {
    return this.failSend === undefined ? super.sendPing() : Promise.reject(this.failSend);
  }

  protected override errorClassOf(e: unknown): MqttErrorClass | undefined {
    const code = (e as { code?: unknown }).code;
    return code === 'quota' ? MqttQuotaError : code === 'timeout' ? MqttTimeoutError : undefined;
  }
}
