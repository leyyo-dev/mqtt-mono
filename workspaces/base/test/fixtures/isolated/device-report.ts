import { asl, Fqn, Isolated } from '@leyyo/core';
import {
  MqttPublisher,
  mqtts,
  PublishTopic,
  publishedTopic,
  type PublishTopicOptions,
} from '@leyyo/mqtt';
import { MqttMemory } from '@leyyo/mqtt/testing';

/** A publisher the isolated class publishes with. */
@MqttPublisher()
@Fqn('mqtt-test.CommandPublisher')
export class CommandPublisher {
  @PublishTopic('devices/{deviceId}/commands')
  send(data: { command: string }, options: PublishTopicOptions): Promise<void> {
    return publishedTopic(data, options);
  }
}

/** A class the tests run in an isolated worker: it publishes, and the main thread sends it. */
@Isolated()
@Fqn('mqtt-test.DeviceReport')
export class DeviceReport {
  /** Publishes one command and answers the correlation id of the worker's call. */
  async publish(deviceId: string): Promise<string> {
    await new CommandPublisher().send({ command: 'reboot' }, { params: { deviceId } });
    return asl.correlationId ?? '';
  }

  /** Publishes with a header only the connection writes; the main thread refuses it. */
  async publishReserved(): Promise<void> {
    await new CommandPublisher().send(
      { command: 'reboot' },
      { params: { deviceId: 'd-0' }, headers: { 'data-version': '9' } },
    );
  }

  /**
   * Removes a retained message through a connection attached in the worker; answers whether that
   * connection opened.
   */
  async clearAttached(topic: string): Promise<boolean> {
    const own = MqttMemory.create().configure({}).attach();
    await own.clearRetained(topic);
    return own.isConnected;
  }

  /**
   * Publishes and removes a retained message through `mqtts.get()` of a worker that attached no
   * connection; answers whether the worker's pool holds one.
   */
  async useByHand(deviceId: string, retained: string): Promise<boolean> {
    const main = mqtts.get();
    await main.publish(`devices/${deviceId}/commands`, { data: { command: 'reboot' } });
    await main.clearRetained(retained);
    return mqtts.find() !== undefined;
  }

  /** Calls a member of `mqtts.get()` that is not relayed. */
  async pingByHand(): Promise<void> {
    await mqtts.get('devices').ping();
  }
}
