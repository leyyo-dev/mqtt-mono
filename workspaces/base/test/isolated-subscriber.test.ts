import { afterEach, beforeEach, describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
import {
  catalog,
  config,
  connections,
  findByFqn,
  isolated,
  lazyRecords,
  logger,
  testResets,
} from '@leyyo/core';
import { testMatch, testTool } from '@leyyo/core/testing';
import { MqttHost, mqtts, mqttSubscribers } from '@leyyo/mqtt';
import { MqttMemory } from '@leyyo/mqtt/testing';

const FQN = 'mqtt-test.IsolatedTelemetrySubscriber';
const FILTER = 'isolated/+/telemetry';
const URL_OF = new URL('./fixtures/isolated/telemetry.subscriber.ts', import.meta.url).href;
const DATA = { options: {}, methods: [{ member: 'received', args: [FILTER] }] };

beforeEach(() => {
  // Worker threads of the tests load the TypeScript sources of the packages, as this process does.
  isolated.$testUseExecArgv(['--conditions=@leyyo/mqtt-mono', '--import', 'tsx']);
});

afterEach(async () => {
  await mqttSubscribers.stop();
  mqttSubscribers.$testReset();
  connections.$testReset();
  mqtts.$testReset();
  config.$testReset();
  catalog.$testReset();
  logger.$testReset();
  await testResets.$testRun();
});

/** The record `leyyo extract` writes for the subscriber; `loads` counts imports on this thread. */
const register = (): { loads: number } => {
  const counter = { loads: 0 };
  lazyRecords.register({
    fqn: FQN,
    kind: 'mqtt-subscriber',
    file: 'test/fixtures/isolated/telemetry.subscriber.ts',
    data: DATA,
    hash: lazyRecords.hashOf('mqtt-subscriber', DATA),
    load: () => {
      counter.loads++;
      return Promise.resolve();
    },
    url: URL_OF,
    isolated: true,
  });
  return counter;
};

describe('a subscriber of @Lazy() @Isolated()', { timeout: 60_000 }, () => {
  test('[mqtt-t245] handles each message in a worker thread of its own in the mqtt context, never loading the class here; the topic crosses in the context and stays masked in its lines', async () => {
    config.load({ sources: [testTool.source()] });
    const counter = register();
    const lines = logger.$testCapture();
    const main = MqttMemory.create().configure({}).attach();
    const host = new MqttHost();
    await host.connect();
    await host.serve();
    try {
      testMatch.same(
        mqttSubscribers.list().map((s) => s.filters),
        [[FILTER]],
      );
      await main.publish('isolated/d-1/telemetry', { data: 'r-1' });
      await testTool.until(() => lines.some((l) => l.message === 'message handled'), {
        timeoutMs: 20_000,
      });
      const handled = lines.find((l) => l.message === 'message handled');
      // The topic crossed intact, in the message and in the context (common-1683); as a `pii`
      // context field it is masked in the worker's lines as in those of the main thread.
      testMatch.like(handled?.fields, {
        data: 'r-1',
        topic: '[Redacted]',
        isTopicIntact: true,
        isTopicInContext: true,
        filter: FILTER,
        isWorker: true,
        kind: 'mqtt',
      });
      // The worker thread handled it in the context the connection opened.
      assert.equal(handled?.fields?.['correlationId'], handled?.context?.correlationId);
      assert.equal(counter.loads, 0);
      assert.equal(findByFqn(FQN), undefined);
      assert.equal(
        lines.filter((l) => l.message === 'an MQTT message could not be handled').length,
        0,
      );
    } finally {
      await host.close();
    }
  });

  test('[mqtt-t246] an error of the handler is revived as its class and logged as a failed message', async () => {
    config.load({ sources: [testTool.source()] });
    register();
    const lines = logger.$testCapture();
    const main = MqttMemory.create().configure({}).attach();
    const host = new MqttHost();
    await host.connect();
    await host.serve();
    try {
      await main.publish('isolated/d-2/telemetry', { data: 'missing' });
      await testTool.until(
        () => lines.some((l) => l.message === 'an MQTT message could not be handled'),
        { timeoutMs: 20_000 },
      );
      const failed = lines.find((l) => l.message === 'an MQTT message could not be handled');
      // Written in the message's context (broker-347), where the topic is masked: a value of it in
      // the error's params is masked too.
      testMatch.like(failed?.error, {
        name: 'leyyo.core.NotFoundError',
        params: { entity: 'device', id: '[Redacted]' },
      });
      assert.ok(failed?.error?.stack?.includes('<isolated worker>'));
    } finally {
      await host.close();
    }
  });

  test('[mqtt-t247] a stop of the subscriber aborts the signal of the worker thread', async () => {
    config.load({ sources: [testTool.source()] });
    register();
    const lines = logger.$testCapture();
    const main = MqttMemory.create().configure({}).attach();
    const host = new MqttHost();
    await host.connect();
    await host.serve();
    try {
      await main.publish('isolated/d-3/telemetry', { data: 'wait' });
      await testTool.until(() => lines.some((l) => l.message === 'message waiting'), {
        timeoutMs: 20_000,
      });
      await mqttSubscribers.stop();
      await testTool.until(() => lines.some((l) => l.message === 'message aborted'), {
        timeoutMs: 20_000,
      });
      await testTool.until(() => isolated.running === 0, { timeoutMs: 20_000 });
      assert.equal(lines.filter((l) => l.message === 'message aborted').length, 1);
    } finally {
      await host.close();
    }
  });

  test('[mqtt-t408] a message whose handler ends its work after the stop is done, and the calls it makes are not cut', async () => {
    config.load({ sources: [testTool.source()] });
    register();
    const lines = logger.$testCapture();
    const main = MqttMemory.create().configure({}).attach();
    const host = new MqttHost();
    await host.connect();
    await host.serve();
    try {
      await main.publish('isolated/d-3/telemetry', { data: 'finish' });
      await testTool.until(() => lines.some((l) => l.message === 'message waiting'), {
        timeoutMs: 20_000,
      });
      await mqttSubscribers.stop();
      // The stop waited for the rest of the work.
      testMatch.like(lines.find((l) => l.message === 'message finished')?.fields, { isCut: false });
      assert.equal(lines.filter((l) => l.level === 'error').length, 0);
    } finally {
      await host.close();
    }
  });
});
