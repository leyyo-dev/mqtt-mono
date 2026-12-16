import { afterEach, describe, test, vi } from 'vitest';
import { strict as assert } from 'node:assert';
import { testMatch, testTool } from '@leyyo/core/testing';
import {
  config,
  connections,
  Input,
  logger,
  Output,
  ServiceUnavailableError,
  tasks,
  testResets,
} from '@leyyo/core';
import {
  MqttAuthenticationError,
  MqttHost,
  MqttPublisher,
  MqttQuotaError,
  mqtts,
  MqttSubscriber,
  mqttSubscribers,
  MqttTimeoutError,
  MqttUnavailableError,
  OnTopic,
  PublishTopic,
  publishedTopic,
} from '@leyyo/mqtt';
import { MqttMemory, mqttTesting } from '@leyyo/mqtt/testing';
import { FlakyMqtt, RefusingMqtt } from './fixtures/flaky.ts';

afterEach(async () => {
  vi.useRealTimers();
  await mqttSubscribers.stop();
  connections.$testReset();
  mqttSubscribers.$testReset();
  mqtts.$testReset();
  config.$testReset();
  await testResets.$testRun();
});

describe('health checks', () => {
  // Last: its subscriber and publisher stay in the registry, bound to the connection `devices`.
  test('[mqtt-t89] an optional connection that cannot open lets the start go on, fails fast, comes back and subscribes its subscribers', async () => {
    vi.useFakeTimers();
    mqttTesting.loadConfig();
    const got: unknown[] = [];
    @MqttSubscriber({ mqtt: 'devices' })
    class TelemetrySubscriber {
      @OnTopic('devices/+/telemetry')
      @Input('leyyo.core.Integer')
      @Output('undefined')
      received(data: number): Promise<void> {
        got.push(data);
        return Promise.resolve();
      }
    }
    @MqttPublisher({ mqtt: 'devices' })
    class TelemetryPublisher {
      @PublishTopic('devices/{deviceId}/telemetry')
      send(data: unknown): Promise<void> {
        return publishedTopic(data, { params: { deviceId: 'd-1' } });
      }
    }
    const devices = FlakyMqtt.flaky('devices').configure({}).optional().attach();
    devices.failOpen = new MqttUnavailableError({ connection: 'devices', op: 'connect' });
    const infra = testTool.infra();
    const host = new MqttHost();
    await host.connect();
    await host.serve();
    assert.equal(mqttSubscribers.list().length, 0);
    const check = infra.checks.get('mqtt-devices');
    assert.equal(check?.critical, false);
    assert.equal(check.connection?.isRequired, false);
    // The subscribers are prepared before the publishers are declared: they decide the opens.
    testMatch.same(check.connection.users, [TelemetrySubscriber.name, TelemetryPublisher.name]);
    await assert.rejects(check.check(new AbortController().signal));
    await assert.rejects(
      devices.publish('devices/d-1/telemetry', { data: 1 }),
      MqttUnavailableError,
    );
    devices.failOpen = undefined;
    await vi.advanceTimersByTimeAsync(1000);
    assert.equal(connections.find('mqtt', 'devices')?.isUp, true);
    assert.equal(mqttSubscribers.list().length, 1);
    await devices.publish('devices/d-1/telemetry', { data: 2 });
    await devices.drain();
    testMatch.same(got, [2]);
    await host.close();
  });
});

describe('tasks of leyyo run', () => {
  // After mqtt-t89: its subscriber and publisher stay in the registry, bound to the connection `devices`.
  test('[mqtt-t90] a task run declares the publishers but subscribes no subscriber; the connection opens on its first publish', async () => {
    mqttTesting.loadConfig();
    const got: unknown[] = [];
    @MqttSubscriber({ mqtt: 'devices' })
    class AlarmSubscriber {
      @OnTopic('devices/+/alarm')
      @Input('leyyo.core.Integer')
      @Output('undefined')
      received(data: number): Promise<void> {
        got.push(data);
        return Promise.resolve();
      }
    }
    assert.equal(AlarmSubscriber.name, 'AlarmSubscriber');
    const devices = MqttMemory.create('devices').configure({ eager: false }).attach();
    const declare = vi.spyOn(devices, 'declare');
    tasks.$testRequest('mqtt.replay');
    try {
      const host = new MqttHost();
      await host.connect();
      await host.serve();
      // No subscriber is mounted in a task, so nothing opens the connection at start.
      assert.equal(devices.isConnected, false);
      testMatch.same(declare.mock.calls, testMatch.someOf([['devices/{deviceId}/telemetry']]));
      assert.equal(mqttSubscribers.list().length, 0);
      await devices.publish('devices/d-1/alarm', { data: 1 });
      assert.equal(devices.isConnected, true);
      await devices.drain();
      testMatch.same(got, []);
      await host.close();
    } finally {
      tasks.$testReset();
    }
  });
});

describe('what a failed call tells of the connection', () => {
  // After mqtt-t90: its subscribers stay in the registry, bound to the connection `devices`.
  test('[mqtt-t91] a throttled or timed-out publish fails that call only; a failed ping marks the connection down', async () => {
    mqttTesting.loadConfig();
    const devices = RefusingMqtt.refusing('devices').configure({}).optional().attach();
    const host = new MqttHost();
    await host.connect();
    await host.serve();
    try {
      devices.failSend = Object.assign(new Error('quota exceeded'), { code: 'quota' });
      const busy = await devices
        .publish('devices/d-1/telemetry', { data: 1 })
        .catch((e: unknown) => e);
      assert.ok(busy instanceof MqttQuotaError);
      assert.equal(busy.params['$status'], 429);
      assert.ok(!(busy instanceof ServiceUnavailableError));
      devices.failSend = Object.assign(new Error('timed out'), { code: 'timeout' });
      const late = await devices
        .publish('devices/d-1/telemetry', { data: 1 })
        .catch((e: unknown) => e);
      assert.ok(late instanceof MqttTimeoutError);
      assert.equal(late.params['$status'], 504);
      assert.equal(connections.find('mqtt', 'devices')?.isUp, true);
      await assert.rejects(devices.ping(), MqttUnavailableError);
      assert.equal(connections.find('mqtt', 'devices')?.isUp, false);
    } finally {
      await host.close();
    }
  });
});

describe('the time limit of a call, the health check and refused grants', () => {
  test('[mqtt-t92] a publish past callTimeoutMs fails with MqttTimeoutError (504); the connection stays up', async () => {
    mqttTesting.loadConfig();
    const devices = RefusingMqtt.refusing('devices')
      .configure({ callTimeoutMs: 20 })
      .optional()
      .attach();
    const host = new MqttHost();
    await host.connect();
    await host.serve();
    try {
      devices.sendGate = new Promise(() => undefined);
      const late = await devices
        .publish('devices/d-1/telemetry', { data: 1 })
        .catch((e: unknown) => e);
      assert.ok(late instanceof MqttTimeoutError);
      testMatch.like(late.params, {
        connection: 'devices',
        driver: 'memory',
        op: 'publish',
        timeoutMs: 20,
        $status: 504,
      });
      assert.equal(connections.find('mqtt', 'devices')?.isUp, true);
    } finally {
      devices.sendGate = undefined;
      await host.close();
    }
  });

  test('[mqtt-t93] a ping the server does not answer within callTimeoutMs is MqttUnavailableError', async () => {
    const mqtt = RefusingMqtt.refusing('silent').configure({ callTimeoutMs: 20 }).attach();
    await mqtt.connect();
    await mqtt.ping();
    mqtt.pingGate = new Promise(() => undefined);
    await assert.rejects(mqtt.ping(), MqttUnavailableError);
    mqtt.pingGate = undefined;
    await mqtt.close();
  });

  test('[mqtt-t94] a subscription the server takes after its subscribe timed out is unsubscribed', async () => {
    const mqtt = RefusingMqtt.refusing('late').configure({ callTimeoutMs: 20 }).attach();
    await mqtt.connect();
    let open: () => void = () => undefined;
    mqtt.subscribeGate = new Promise((resolve) => {
      open = resolve;
    });
    await assert.rejects(
      mqtt.subscribe({ filters: 'devices/+/telemetry', handler: () => Promise.resolve() }),
      MqttTimeoutError,
    );
    open();
    await testTool.settle(5);
    testMatch.same(mqtt.unsubscribed, ['devices/+/telemetry']);
    await mqtt.close();
  });

  test('[mqtt-t95] an open past callTimeoutMs fails with MqttTimeoutError; the open that ends later leaves it open', async () => {
    const mqtt = RefusingMqtt.refusing('slow-open').configure({ callTimeoutMs: 20 }).attach();
    let open: () => void = () => undefined;
    mqtt.openGate = new Promise((resolve) => {
      open = resolve;
    });
    await assert.rejects(mqtt.connect(), MqttTimeoutError);
    assert.equal(mqtt.isConnected, false);
    open();
    await testTool.settle(5);
    assert.equal(mqtt.isConnected, true);
    await mqtt.close();
  });

  test('[mqtt-t96] refused credentials or grants fail the call with MqttAuthenticationError; the connection stays up', async () => {
    mqttTesting.loadConfig();
    const devices = RefusingMqtt.refusing('devices').configure({}).optional().attach();
    const host = new MqttHost();
    await host.connect();
    await host.serve();
    try {
      devices.failSend = Object.assign(new Error('not authorized'), { code: 'auth' });
      const refused = await devices
        .publish('devices/d-1/telemetry', { data: 1 })
        .catch((e: unknown) => e);
      assert.ok(refused instanceof MqttAuthenticationError);
      assert.ok(!(refused instanceof ServiceUnavailableError));
      assert.equal(connections.find('mqtt', 'devices')?.isUp, true);
    } finally {
      await host.close();
    }
  });

  test('[mqtt-t97] callTimeoutMs, handlerGraceMs and maxPending out of their ranges are refused', () => {
    for (const options of [
      { callTimeoutMs: -1 },
      { callTimeoutMs: 3_600_001 },
      { handlerGraceMs: 600_001 },
      { handlerGraceMs: 1.5 },
      { maxPending: 0 },
      { maxPending: 1_000_001 },
    ]) {
      assert.throws(
        () => MqttMemory.named('bad').configure(options).attach(),
        testMatch.error({ code: 'leyyo.mqtt.invalid-options' }),
      );
      mqtts.$testReset();
    }
  });
  test('[mqtt-t98] a close whose connection never closes ends within callTimeoutMs and says so once', async () => {
    const lines = logger.$testCapture();
    try {
      const mqtt = RefusingMqtt.refusing('stuck-close').configure({ callTimeoutMs: 30 }).attach();
      await mqtt.connect();
      mqtt.closeGate = new Promise(() => undefined);
      const started = Date.now();
      await mqtt.close();
      assert.ok(Date.now() - started < 1000);
      assert.equal(mqtt.isConnected, false);
      assert.equal(
        lines.filter((l) =>
          l.message.startsWith('an MQTT connection did not close within callTimeoutMs'),
        ).length,
        1,
      );
    } finally {
      logger.$testReset();
    }
  });

  test('[mqtt-t268] a close given up past its limit aborts the driver with MqttTimeoutError', async () => {
    logger.$testCapture();
    try {
      const mqtt = RefusingMqtt.refusing('stuck-close').configure({ callTimeoutMs: 0 }).attach();
      await mqtt.connect();
      mqtt.closeGate = new Promise(() => undefined);
      await mqtt.close(60);
      assert.equal(mqtt.isConnected, false);
      assert.ok(mqtt.closeSignals.at(-1)?.reason instanceof MqttTimeoutError);
    } finally {
      logger.$testReset();
    }
  });

  test('[mqtt-t269] an open that never settles does not refuse the connects after a close; its late end leaves the newer connection open', async () => {
    const lines = logger.$testCapture();
    try {
      const mqtt = RefusingMqtt.refusing('stuck-open').configure({ callTimeoutMs: 0 }).attach();
      const stuck = Promise.withResolvers<undefined>();
      mqtt.openGate = stuck.promise;
      const first = mqtt.connect().catch((e: unknown) => e);
      await testTool.settle(5);
      await mqtt.close();
      mqtt.openGate = undefined;
      await mqtt.connect();
      assert.equal(mqtt.isConnected, true);
      stuck.resolve(undefined);
      assert.ok((await first) instanceof MqttUnavailableError);
      assert.equal(mqtt.isConnected, true);
      assert.equal(
        lines.filter((l) =>
          l.message.startsWith('an abandoned MQTT open settled after a newer connection started'),
        ).length,
        1,
      );
      await mqtt.close();
    } finally {
      logger.$testReset();
    }
  });

  test('[mqtt-t270] the late end of an open given up by a close is closed with a signal of the base', async () => {
    const mqtt = RefusingMqtt.refusing('late-open').configure({ callTimeoutMs: 0 }).attach();
    const late = Promise.withResolvers<undefined>();
    mqtt.openGate = late.promise;
    const first = mqtt.connect().catch((e: unknown) => e);
    await testTool.settle(5);
    await mqtt.close();
    const closes = mqtt.closeSignals.length;
    late.resolve(undefined);
    assert.ok((await first) instanceof MqttUnavailableError);
    assert.equal(mqtt.isConnected, false);
    assert.equal(mqtt.closeSignals.length, closes + 1);
    assert.ok(mqtt.closeSignals.at(-1) instanceof AbortSignal);
  });
});

describe('the subscribers in the health check', () => {
  test('[mqtt-t288] the check lists the subscribers; one the server refused after a new session makes it DOWN', async () => {
    mqttTesting.loadConfig();
    const infra = testTool.infra();
    // `devices`: the subscriber of an earlier test stays bound to it.
    const devices = FlakyMqtt.flaky('devices').configure({}).attach();
    const host = new MqttHost();
    await host.connect();
    await host.serve();
    try {
      const sub = await devices.subscribe({
        filters: 'stocks/+/counted',
        group: 'counters',
        handler: () => Promise.resolve(),
      });
      const check = infra.checks.get('mqtt-devices');
      assert.equal(check?.critical, false);
      // The subscribers of the tests before run on this connection too; this one is looked at.
      const read = async (): Promise<{ status: string; mine: unknown[] }> => {
        const result = (await check.check(new AbortController().signal)) as {
          status: string;
          details: { subscribers: { filters: string[] }[] };
        };
        return {
          status: result.status,
          mine: result.details.subscribers.filter((s) => s.filters.includes('stocks/+/counted')),
        };
      };
      testMatch.same(await read(), {
        status: 'UP',
        mine: [
          { filters: ['stocks/+/counted'], group: 'counters', status: 'running', handling: 0 },
        ],
      });
      devices.failSubscribe = new Error('not authorized');
      logger.$testCapture();
      await devices.newSession();
      logger.$testReset();
      testMatch.same(await read(), {
        status: 'DOWN',
        mine: [{ filters: ['stocks/+/counted'], group: 'counters', status: 'down', handling: 0 }],
      });
      // The next new session subscribes every subscriber, the others of the connection too.
      devices.failSubscribe = undefined;
      await devices.newSession();
      testMatch.like(await read(), { status: 'UP', mine: [{ status: 'running' }] });
      await sub.stop();
      testMatch.like(await read(), { status: 'UP', mine: [] });
    } finally {
      await host.close();
    }
  });
});
