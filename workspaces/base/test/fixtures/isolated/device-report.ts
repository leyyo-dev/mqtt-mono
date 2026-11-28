import { asl, Fqn, Isolated } from '@leyyo/core';
import { MqttPublisher, PublishTopic, publishedTopic, type PublishTopicOptions } from '@leyyo/mqtt';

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
}
