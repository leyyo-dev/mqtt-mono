import { afterEach, describe, onTestFinished, test } from 'vitest';
import { strict as assert } from 'node:assert';
import { testTool } from '@leyyo/core/testing';
import { testResets } from '@leyyo/core';
import { AedesProvider } from '@leyyo/mqtt-aedes';
import { mqttjs } from '@leyyo/mqtt-js/sdk';

afterEach(async () => {
  await testResets.$testRun();
});

describe('a client that never reads the messages it publishes to itself', () => {
  for (const [id, clean] of [
    ['mqtt-t399', true],
    ['mqtt-t400', false],
  ] as const) {
    test(`[${id}] the broker stops reading from it, so its memory stays bounded; it gets them all once it reads (clean: ${String(clean)})`, async () => {
      const broker = AedesProvider.create().broker({ port: 0, host: '127.0.0.1' }).attach();
      const { port } = await broker.listen();
      const native = mqttjs.connect(`mqtt://127.0.0.1:${String(port)}`, {
        protocolVersion: 4,
        reconnectPeriod: 0,
        keepalive: 0,
        clean,
        clientId: 'unread',
      });
      onTestFinished(async () => {
        await native.endAsync(true);
        await broker.close();
      });
      const got: number[] = [];
      native.on('message', (_topic, payload) => got.push(payload.readUInt32BE(0)));
      await new Promise((resolve) => native.once('connect', resolve));
      await native.subscribeAsync('jobs/#', { qos: 1 });
      let taken = 0;
      (
        broker.native as { on(event: 'publish', run: (packet: { topic: string }) => void): void }
      ).on('publish', (packet) => {
        taken += packet.topic === 'jobs/1' ? 1 : 0;
      });
      native.stream.pause();
      const count = 2000;
      for (let n = 0; n < count; n++) {
        const payload = Buffer.alloc(20_000);
        payload.writeUInt32BE(n);
        native.publish('jobs/1', payload, { qos: 1 }, () => undefined);
      }
      await testTool.settle(1000);
      assert.ok(taken < count / 4, `the broker took ${String(taken)} of ${String(count)}`);
      native.stream.resume();
      await testTool.until(() => got.length === count, { timeoutMs: 15_000 });
      assert.deepEqual(
        got,
        Array.from({ length: count }, (_v, n) => n),
      );
    }, 30_000);
  }
});
