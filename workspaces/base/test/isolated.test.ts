import { afterEach, describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
import {
  asl,
  connections,
  DeveloperError,
  isolated,
  testResets,
  tracing,
  type IsolatedRunOptions,
} from '@leyyo/core';
import { testTool } from '@leyyo/core/testing';
import { MqttHost, mqtts, mqttSubscribers, type MqttMessage } from '@leyyo/mqtt';
import { MqttMemory } from '@leyyo/mqtt/testing';
import type { DeviceReport } from './fixtures/isolated/device-report.ts';
import { FakeTracer } from './fixtures/fake-tracer.ts';

afterEach(async () => {
  await mqttSubscribers.stop();
  mqttSubscribers.$testReset();
  connections.$testReset();
  mqtts.$testReset();
  await testResets.$testRun();
});

/** The worker loads the TypeScript sources, as the test process does. */
const OPTIONS: IsolatedRunOptions = {
  execArgv: ['--conditions=@leyyo/mqtt-mono', '--import', 'tsx'],
};
const report = isolated.entry<DeviceReport>(
  'mqtt-test.DeviceReport',
  new URL('./fixtures/isolated/device-report.ts', import.meta.url),
);

describe('isolated workers', { timeout: 30_000 }, () => {
  /** A memory connection served to workers, and the messages of a format it delivered. */
  async function served(
    format: 'json' | 'text' | 'binary' = 'json',
    filters = 'devices/+/commands',
  ): Promise<{ received: MqttMessage[]; close: () => Promise<void> }> {
    const mqtt = MqttMemory.create().configure({}).attach();
    await mqtt.connect();
    const host = new MqttHost();
    await host.connect();
    await host.serve();
    const received: MqttMessage[] = [];
    const subscription = await mqtt.subscribe({
      filters,
      format,
      handler: (message) => {
        received.push(message);
        return Promise.resolve();
      },
    });
    return {
      received,
      close: async () => {
        await subscription.stop();
        await host.close();
      },
    };
  }

  test('[mqtt-t276] the publishes a worker starts at once leave the main thread in the order it made them', async () => {
    const { received, close } = await served();
    await report.run('publishAtOnce', [20], OPTIONS);
    await testTool.until(() => received.length === 20);
    assert.deepEqual(
      received.map((m) => m.topic),
      Array.from({ length: 20 }, (_, index) => `devices/d-${String(index)}/commands`),
    );
    await close();
  });

  test('[mqtt-t277] text and binary data of a worker cross as they are', async () => {
    const { received: texts, close } = await served('text', 'devices/d-text/commands');
    const binaries: MqttMessage[] = [];
    const binary = await mqtts.get().subscribe({
      filters: 'devices/d-bin/commands',
      format: 'binary',
      handler: (message) => {
        binaries.push(message);
        return Promise.resolve();
      },
    });
    await report.run('publishRaw', ['çay ☕', [0, 1, 254, 255]], OPTIONS);
    await testTool.until(() => texts.length === 1 && binaries.length === 1);
    assert.equal(texts[0]?.data, 'çay ☕');
    const bytes = binaries[0]?.data;
    assert.ok(Buffer.isBuffer(bytes));
    assert.deepEqual([...bytes], [0, 1, 254, 255]);
    await binary.stop();
    await close();
  });

  test('[mqtt-t297] the deadline of a message a worker publishes crosses to the main thread connection', async () => {
    const { received, close } = await served();
    const at = Date.now() + 60_000;
    await report.run('publishWithDeadline', [at], OPTIONS);
    await testTool.until(() => received.length === 2);
    assert.deepEqual(
      received.map((m) => m.headers['deadline']),
      [new Date(at).toISOString(), new Date(at).toISOString()],
    );
    await close();
  });

  test('[mqtt-t278] the trace of the worker reaches the publish of the main thread (traceparent)', async () => {
    tracing.use(new FakeTracer());
    const { received, close } = await served();
    const traceId = '4bf92f3577b34da6a3ce929d0e0e4736';
    await report.run('publishTraced', [traceId], OPTIONS);
    await testTool.until(() => received.length === 1);
    assert.match(String(received[0]?.headers['traceparent']), new RegExp(`^00-${traceId}-`));
    await close();
  });

  test('[mqtt-t219] a publish in an isolated worker goes out on the main thread connection with the call context; its error comes back', async () => {
    const mqtt = MqttMemory.create().configure({}).attach();
    await mqtt.connect();
    const host = new MqttHost();
    await host.connect();
    await host.serve();
    const received: MqttMessage[] = [];
    const subscription = await mqtt.subscribe({
      filters: 'devices/+/commands',
      handler: (message) => {
        received.push(message);
        return Promise.resolve();
      },
    });
    const { workerId, callerId } = await asl.run('cron', async () => ({
      workerId: await report.run('publish', ['d-7'], OPTIONS),
      callerId: asl.correlationId,
    }));
    assert.equal(workerId, callerId);
    await testTool.until(() => received.length === 1);
    const [message] = received;
    assert.equal(message?.topic, 'devices/d-7/commands');
    assert.deepEqual(message.data, { command: 'reboot' });
    assert.equal(message.headers['correlation-id'], callerId);

    const refused = await report.run('publishReserved', [], OPTIONS).then(
      () => undefined,
      (e: unknown) => e,
    );
    assert.ok(refused instanceof DeveloperError);
    assert.equal(refused.code, 'leyyo.mqtt.reserved-header');
    assert.match(refused.stack ?? '', /<isolated main thread> \(relay leyyo\.mqtt\.publish\)/);
    await subscription.stop();
    await host.close();
    assert.equal(isolated.relay.has('leyyo.mqtt.publish'), false);
  });

  test('[mqtt-t243] clearRetained in an isolated worker goes to the main thread connection, its error comes back, and the relay is removed at shutdown', async () => {
    const mqtt = MqttMemory.create().configure({}).attach();
    await mqtt.connect();
    const host = new MqttHost();
    await host.connect();
    await host.serve();
    assert.equal(isolated.relay.has('leyyo.mqtt.clear-retained'), true);
    await mqtt.publish('settings/level', { data: 3, retain: true });
    assert.equal(mqtt.native.retained.has('settings/level'), true);

    // The connection attached in the worker never opens: its clearRetained is relayed.
    const opened = await report.run('clearAttached', ['settings/level'], OPTIONS);
    assert.equal(opened, false);
    assert.equal(mqtt.native.retained.has('settings/level'), false);

    // A filter is no topic: refused on the main thread, revived in the worker as its class.
    const refused = await report.run('clearAttached', ['settings/+'], OPTIONS).then(
      () => undefined,
      (e: unknown) => e,
    );
    assert.ok(refused instanceof DeveloperError);
    assert.equal(refused.code, 'leyyo.mqtt.invalid-topic');
    assert.match(
      refused.stack ?? '',
      /<isolated main thread> \(relay leyyo\.mqtt\.clear-retained\)/,
    );
    await host.close();
    assert.equal(isolated.relay.has('leyyo.mqtt.clear-retained'), false);
  });

  test('[mqtt-t244] mqtts.get() in an isolated worker is a stand-in: its publish and clearRetained go to the main thread, other members are refused, nothing is attached there', async () => {
    const mqtt = MqttMemory.create().configure({}).attach();
    await mqtt.connect();
    const host = new MqttHost();
    await host.connect();
    await host.serve();
    await mqtt.publish('settings/mode', { data: 'eco', retain: true });
    const received: MqttMessage[] = [];
    const subscription = await mqtt.subscribe({
      filters: 'devices/+/commands',
      handler: (message) => {
        received.push(message);
        return Promise.resolve();
      },
    });
    const { attached, callerId } = await asl.run('cron', async () => ({
      attached: await report.run('useByHand', ['d-9', 'settings/mode'], OPTIONS),
      callerId: asl.correlationId,
    }));
    assert.equal(attached, false);
    await testTool.until(() => received.length === 1);
    const [message] = received;
    assert.equal(message?.topic, 'devices/d-9/commands');
    assert.equal(message.headers['correlation-id'], callerId);
    assert.equal(mqtt.native.retained.has('settings/mode'), false);

    const refused = await report.run('pingByHand', [], OPTIONS).then(
      () => undefined,
      (e: unknown) => e,
    );
    assert.ok(refused instanceof DeveloperError);
    assert.equal(refused.code, 'leyyo.mqtt.isolated-not-relayed');
    assert.equal(refused.params['member'], 'ping');
    await subscription.stop();
    await host.close();
  });
});
