import { afterEach, describe, test, vi } from 'vitest';
import { strict as assert } from 'node:assert';
import { testMatch, testTool } from '@leyyo/core/testing';
import { config, connections, Input, logger, Output, testResets } from '@leyyo/core';
import {
  MqttAuthenticationError,
  MqttHost,
  mqtts,
  MqttSubscriber,
  mqttSubscribers,
  MqttUnavailableError,
  OnTopic,
} from '@leyyo/mqtt';
import { mqttTesting } from '@leyyo/mqtt/testing';
import { FlakyMqtt } from './fixtures/flaky.ts';

afterEach(async () => {
  vi.useRealTimers();
  await mqttSubscribers.stop();
  connections.$testReset();
  mqttSubscribers.$testReset();
  mqtts.$testReset();
  config.$testReset();
  await testResets.$testRun();
});

describe('subscribers of an optional connection that comes back', () => {
  test('[mqtt-t237] a subscriber that fails to subscribe with another error than 503 keeps waiting, is tried again with backoff and then receives; the check is DOWN meanwhile', async () => {
    vi.useFakeTimers();
    logger.$testCapture();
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
    const devices = FlakyMqtt.flaky('devices').configure({}).optional().attach();
    devices.failOpen = new MqttUnavailableError({ connection: 'devices', op: 'connect' });
    const infra = testTool.infra();
    const host = new MqttHost();
    try {
      await host.connect();
      await host.serve();
      testMatch.same(mqttSubscribers.waiting('devices'), [TelemetrySubscriber.name]);
      const check = infra.checks.get('mqtt-devices');
      assert.ok(check !== undefined);
      // Back, but the first subscribe is refused with an error that is not a 503.
      devices.failOpen = undefined;
      devices.failSubscribe = new MqttAuthenticationError({
        connection: 'devices',
        op: 'subscribe',
      });
      await vi.advanceTimersByTimeAsync(1000);
      const connection = connections.find('mqtt', 'devices');
      assert.equal(connection?.isUp, true);
      assert.equal(connection.isRestoring, true);
      assert.equal(mqttSubscribers.list().length, 0);
      testMatch.like(await check.check(new AbortController().signal), {
        status: 'DOWN',
        details: { waiting: [TelemetrySubscriber.name], connection: 'restoring' },
      });
      // Still refused at the next run: kept, never dropped.
      await vi.advanceTimersByTimeAsync(1000);
      testMatch.same(mqttSubscribers.waiting('devices'), [TelemetrySubscriber.name]);
      devices.failSubscribe = undefined;
      await vi.advanceTimersByTimeAsync(4000);
      assert.equal(connection.isRestoring, false);
      testMatch.same(mqttSubscribers.waiting('devices'), []);
      assert.equal(mqttSubscribers.list().length, 1);
      await devices.publish('devices/d-1/telemetry', { data: 7 });
      await devices.drain();
      testMatch.same(got, [7]);
      // Mounted: nothing waits, the subscriber runs.
      testMatch.same(await check.check(new AbortController().signal), {
        status: 'UP',
        details: {
          subscribers: [{ filters: ['devices/+/telemetry'], status: 'running', handling: 0 }],
        },
      });
    } finally {
      await host.close();
    }
  });
});
