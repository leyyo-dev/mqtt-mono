import { afterEach, describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
import { testMatch } from '@leyyo/core/testing';
import type { HookSet } from '@leyyo/core';
import {
  MqttHost,
  mqtts,
  MqttSetup,
  MqttSubscriber,
  mqttSubscribers,
  OnTopic,
  type MqttHook,
  type MqttSettings,
  type MqttWireFilter,
} from '@leyyo/mqtt';
import { MqttMemory, type MqttMemoryOptions } from '@leyyo/mqtt/testing';

/** A memory connection that counts what it unsubscribes and lets a test hand it a message. */
class CountingMemory extends MqttMemory {
  static createCounting(name: string): MqttSetup<CountingMemory, MqttMemoryOptions> {
    return new MqttSetup<CountingMemory, MqttMemoryOptions>(
      name,
      (settings, n, _library, hooks) => new CountingMemory(n, settings, hooks),
      undefined,
    );
  }

  /** The filters unsubscribed on the server. */
  readonly unsubscribed: string[] = [];

  protected constructor(
    name: string,
    settings: MqttSettings<MqttMemoryOptions, MqttMemoryOptions>,
    hooks: HookSet<MqttHook> | undefined,
  ) {
    super(name, settings, hooks);
  }

  protected override unsubscribeWire(filters: readonly MqttWireFilter[]): Promise<void> {
    this.unsubscribed.push(...filters.map((f) => f.filter));
    return super.unsubscribeWire(filters);
  }

  /** A message the server sent, as the driver hands it on; resolves when it may be acknowledged. */
  deliver(topic: string, data: unknown): Promise<void> {
    return this.receive({
      topic,
      payload: Buffer.from(JSON.stringify(data)),
      qos: 1,
      isRetained: false,
      isDuplicate: false,
      headers: {},
    });
  }
}

/** Mounted by the host at its bootstrap. */
@MqttSubscriber({ mqtt: 'persistent' })
export class TelemetrySubscriber {
  @OnTopic('devices/+/telemetry')
  received(): Promise<void> {
    return Promise.resolve();
  }
}

afterEach(() => {
  mqttSubscribers.$testReset();
  mqtts.$testReset();
});

describe('[14.1] sessions', () => {
  test('[14.1.1] a shutdown closes the connections without unsubscribing, so a persistent session keeps its subscriptions', async () => {
    const mqtt = CountingMemory.createCounting('persistent').configure({}).attach();
    const host = new MqttHost();
    await host.connect();
    testMatch.same(
      mqttSubscribers.list().map((s) => s.filters),
      [['devices/+/telemetry']],
    );
    await host.close();
    assert.equal(mqtt.isConnected, false);
    testMatch.same(mqtt.unsubscribed, []);
  });

  test('[14.1.2] a message that comes for a paused subscriber is kept and handled when it resumes', async () => {
    const mqtt = CountingMemory.createCounting('paused').configure({}).attach();
    await mqtt.connect();
    const got: unknown[] = [];
    const subscription = await mqtt.subscribe({
      filters: 'alerts/fire',
      handler: (message) => {
        got.push(message.data);
        return Promise.resolve();
      },
    });
    await mqtt.$leyyo.pauseReaders({ target: 'alerts/fire' });
    // Sent by the server before it took the unsubscribe of the pause.
    await mqtt.deliver('alerts/fire', { id: 1 });
    await mqtt.drain();
    testMatch.same(got, []);
    await mqtt.$leyyo.resumeReaders({ target: 'alerts/fire' });
    await mqtt.drain();
    testMatch.same(got, [{ id: 1 }]);
    await subscription.stop();
    await mqtt.close();
  });
});
