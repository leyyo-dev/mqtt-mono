import { afterEach, describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
import {
  asl,
  connections,
  DeveloperError,
  isolated,
  testResets,
  type IsolatedRunOptions,
} from '@leyyo/core';
import { testTool } from '@leyyo/core/testing';
import { MqttHost, mqtts, mqttSubscribers, type MqttMessage } from '@leyyo/mqtt';
import { MqttMemory } from '@leyyo/mqtt/testing';
import type { DeviceReport } from './fixtures/isolated/device-report.ts';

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
  test('[mqtt-t219] a publish in an isolated worker goes out on the main thread connection with the call context; its error comes back', async () => {
    const mqtt = MqttMemory.create().configure({}).attach();
    await mqtt.connect();
    const host = new MqttHost();
    await host.connect();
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
});
