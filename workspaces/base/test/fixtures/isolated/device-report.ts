import { asl, Fqn, Isolated, tracing } from '@leyyo/core';
import { FakeTracer } from '../fake-tracer.ts';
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

  /** Starts `count` publishes at once, without awaiting one before the next. */
  async publishAtOnce(count: number): Promise<void> {
    const publisher = new CommandPublisher();
    await Promise.all(
      Array.from({ length: count }, (_, index) =>
        publisher.send({ command: 'reboot' }, { params: { deviceId: `d-${String(index)}` } }),
      ),
    );
  }

  /** Publishes a `text` and a `binary` payload through `mqtts.get()`. */
  async publishRaw(text: string, bytes: number[]): Promise<void> {
    const main = mqtts.get();
    await main.publish('devices/d-text/commands', { data: text, format: 'text' });
    await main.publish('devices/d-bin/commands', {
      data: Uint8Array.from(bytes),
      format: 'binary',
    });
  }

  /** Publishes in a span of a trace of its own, as `@leyyo/app-otel` would in the worker. */
  async publishTraced(traceId: string): Promise<void> {
    const tracer = new FakeTracer(traceId);
    tracing.use(tracer);
    const span = tracer.start('report', 'internal', undefined);
    await span.within(() =>
      new CommandPublisher().send({ command: 'reboot' }, { params: { deviceId: 'd-t' } }),
    );
  }

  /** Publishes with a deadline given as a `Date`, by a publisher and by hand. */
  async publishWithDeadline(at: number): Promise<void> {
    await new CommandPublisher().send(
      { command: 'reboot' },
      { params: { deviceId: 'd-dl' }, deadline: new Date(at) },
    );
    await mqtts
      .get()
      .publish('devices/d-dl/commands', { data: { command: 'stop' }, deadline: new Date(at) });
  }

  /** Calls a member of `mqtts.get()` that is not relayed. */
  async pingByHand(): Promise<void> {
    await mqtts.get('devices').ping();
  }
}
