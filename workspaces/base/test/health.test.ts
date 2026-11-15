import { afterEach, describe, test, vi } from 'vitest';
import { strict as assert } from 'node:assert';
import { testMatch } from '@leyyo/core/testing';
import { config, connections, tasks } from '@leyyo/core';
import '@leyyo/app-infra';
import { health } from '@leyyo/app-infra';
import {
  MqttHost,
  MqttPublisher,
  mqtts,
  MqttSubscriber,
  mqttSubscribers,
  MqttUnavailableError,
  OnTopic,
  PublishTopic,
  publishedTopic,
} from '@leyyo/mqtt';
import { MqttMemory, mqttTesting } from '@leyyo/mqtt/testing';
import { FlakyMqtt } from './fixtures/flaky.ts';

afterEach(async () => {
  vi.useRealTimers();
  await mqttSubscribers.stop();
  connections.$testReset();
  mqttSubscribers.$testReset();
  mqtts.$testReset();
  health.$testReset();
  config.$testReset();
});

describe('[8.1] health checks', () => {
  // Last: its subscriber and publisher stay in the registry, bound to the connection `devices`.
  test('[8.1.3] an optional connection that cannot open lets the start go on, fails fast, comes back and subscribes its subscribers', async () => {
    vi.useFakeTimers();
    mqttTesting.loadConfig();
    const got: unknown[] = [];
    @MqttSubscriber({ mqtt: 'devices' })
    class TelemetrySubscriber {
      @OnTopic('devices/+/telemetry')
      received(data: unknown): Promise<void> {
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
    devices.failOpen = new MqttUnavailableError({ mqtt: 'devices', op: 'connect' });
    const host = new MqttHost();
    await host.connect();
    assert.equal(mqttSubscribers.list().length, 0);
    testMatch.like((await health.check()).components['mqtt-devices'], {
      status: 'DOWN',
      critical: false,
      required: false,
      usedBy: [TelemetryPublisher.name, TelemetrySubscriber.name],
    });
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

describe('[8.2] tasks of leyyo run', () => {
  // After [8.1.3]: its subscriber and publisher stay in the registry, bound to the connection `devices`.
  test('[8.2.1] a task run opens the connection and declares the publishers but subscribes no subscriber', async () => {
    mqttTesting.loadConfig();
    const got: unknown[] = [];
    @MqttSubscriber({ mqtt: 'devices' })
    class AlarmSubscriber {
      @OnTopic('devices/+/alarm')
      received(data: unknown): Promise<void> {
        got.push(data);
        return Promise.resolve();
      }
    }
    assert.equal(AlarmSubscriber.name, 'AlarmSubscriber');
    const devices = MqttMemory.create('devices').configure({}).attach();
    const declare = vi.spyOn(devices, 'declare');
    tasks.$testRequest('mqtt.replay');
    try {
      const host = new MqttHost();
      await host.connect();
      assert.equal(devices.isConnected, true);
      testMatch.same(declare.mock.calls, testMatch.someOf([['devices/{deviceId}/telemetry']]));
      assert.equal(mqttSubscribers.list().length, 0);
      await devices.publish('devices/d-1/alarm', { data: 1 });
      await devices.drain();
      testMatch.same(got, []);
      await host.close();
    } finally {
      tasks.$testReset();
    }
  });
});
