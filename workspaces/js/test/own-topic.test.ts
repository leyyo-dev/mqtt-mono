import { afterEach, describe, onTestFinished, test } from 'vitest';
import { testMatch, testTool } from '@leyyo/core/testing';
import { testResets } from '@leyyo/core';
import { AedesProvider } from '@leyyo/mqtt-aedes';
import { MqttJs } from '@leyyo/mqtt-js';

afterEach(async () => {
  await testResets.$testRun();
});

describe('a connection that subscribes to the topic it publishes on, on aedes', () => {
  for (const [id, clean] of [
    ['mqtt-t397', true],
    ['mqtt-t398', false],
  ] as const) {
    test(`[${id}] a publish is acknowledged before its own handler runs, and the messages come in their order (clean: ${String(clean)})`, async () => {
      const broker = AedesProvider.create().broker({ port: 0, host: '127.0.0.1' }).attach();
      const { port } = await broker.listen();
      const mqtt = MqttJs.create('own')
        .configure({
          url: `mqtt://127.0.0.1:${String(port)}`,
          protocolVersion: 4,
          callTimeoutMs: 400,
          ...(clean ? {} : { clean, clientId: 'own-1' }),
        })
        .attach();
      onTestFinished(async () => {
        await mqtt.close();
        await broker.close();
      });
      await mqtt.connect();
      const got: number[] = [];
      let waitMs = 800;
      await mqtt.subscribe<number>({
        filters: 'jobs/+',
        qos: 1,
        handler: async (m) => {
          got.push(m.data);
          await testTool.settle(waitMs);
        },
      });
      await mqtt.publish('jobs/1', { data: 0, qos: 1 });
      await testTool.until(() => got.length === 1);
      await testTool.settle(waitMs);
      waitMs = 0;
      const numbers = Array.from({ length: 30 }, (_, index) => index + 1);
      await Promise.all(numbers.map((n) => mqtt.publish('jobs/1', { data: n, qos: 1 })));
      await testTool.until(() => got.length === 31);
      testMatch.same(got, [0, ...numbers]);
      // A QoS 0 message between them is not lost.
      await Promise.all(
        numbers.map((n) => mqtt.publish('jobs/1', { data: 100 + n, qos: n % 3 === 0 ? 0 : 1 })),
      );
      await testTool.settle(200);
      testMatch.same(
        got.slice(31).sort((a, b) => a - b),
        numbers.map((n) => 100 + n),
      );
    });
  }
});
