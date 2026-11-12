import { afterEach, describe, expect, it, vi } from 'vitest';
import { config, connections, tasks } from '@leyyo/core';
import '@leyyo/app-infra';
import { health } from '@leyyo/app-infra';
import {
  MqttHost,
  MqttPublisher,
  mqtts,
  MqttSetup,
  MqttSubscriber,
  mqttSubscribers,
  MqttUnavailableError,
  OnTopic,
  PublishTopic,
  publishedTopic,
} from '@leyyo/mqtt';
import { MqttMemory, type MqttMemoryOptions } from '@leyyo/mqtt/testing';

/** A memory MQTT connection whose open fails while `failOpen` is set. */
class FlakyMqtt extends MqttMemory {
  failOpen: Error | undefined;

  /** The setup of a flaky connection. */
  static flaky(name: string): MqttSetup<FlakyMqtt, MqttMemoryOptions> {
    return new MqttSetup<FlakyMqtt, MqttMemoryOptions>(
      name,
      (settings, n, _library, hooks) => new FlakyMqtt(n, settings, hooks),
      undefined,
    );
  }

  protected override open(): Promise<void> {
    return this.failOpen === undefined ? super.open() : Promise.reject(this.failOpen);
  }
}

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
  it('[8.1.1] every connection gets a non-critical check once @leyyo/app-infra is loaded', async () => {
    config.load({ sources: [{ name: 'test', keys: () => [], get: () => undefined }] });
    const main = MqttMemory.create('main').configure({}).attach();
    const host = new MqttHost();
    await host.connect();
    const report = await health.check();
    expect(report.components['mqtt-main']).toMatchObject({ status: 'UP', critical: false });
    await main.close();
    await host.close();
  });

  it('[8.1.2] a required connection that cannot open stops the start', async () => {
    config.load({ sources: [{ name: 'test', keys: () => [], get: () => undefined }] });
    const main = FlakyMqtt.flaky('main').configure({}).attach();
    main.failOpen = new MqttUnavailableError({ mqtt: 'main', op: 'connect' });
    await expect(new MqttHost().connect()).rejects.toBeInstanceOf(MqttUnavailableError);
  });

  // Last: its subscriber and publisher stay in the registry, bound to the connection `devices`.
  it('[8.1.3] an optional connection that cannot open lets the start go on, fails fast, comes back and subscribes its subscribers', async () => {
    vi.useFakeTimers();
    config.load({ sources: [{ name: 'test', keys: () => [], get: () => undefined }] });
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
    expect(mqttSubscribers.list()).toHaveLength(0);
    expect((await health.check()).components['mqtt-devices']).toMatchObject({
      status: 'DOWN',
      critical: false,
      required: false,
      usedBy: [TelemetryPublisher.name, TelemetrySubscriber.name],
    });
    await expect(devices.publish('devices/d-1/telemetry', { data: 1 })).rejects.toBeInstanceOf(
      MqttUnavailableError,
    );
    devices.failOpen = undefined;
    await vi.advanceTimersByTimeAsync(1000);
    expect(connections.find('mqtt', 'devices')?.isUp).toBe(true);
    expect(mqttSubscribers.list()).toHaveLength(1);
    await devices.publish('devices/d-1/telemetry', { data: 2 });
    await devices.drain();
    expect(got).toEqual([2]);
    await host.close();
  });
});

describe('[8.2] tasks of leyyo run', () => {
  // After [8.1.3]: its subscriber and publisher stay in the registry, bound to the connection `devices`.
  it('[8.2.1] a task run opens the connection and declares the publishers but subscribes no subscriber', async () => {
    config.load({ sources: [{ name: 'test', keys: () => [], get: () => undefined }] });
    const got: unknown[] = [];
    @MqttSubscriber({ mqtt: 'devices' })
    class AlarmSubscriber {
      @OnTopic('devices/+/alarm')
      received(data: unknown): Promise<void> {
        got.push(data);
        return Promise.resolve();
      }
    }
    expect(AlarmSubscriber.name).toBe('AlarmSubscriber');
    const devices = MqttMemory.create('devices').configure({}).attach();
    const declare = vi.spyOn(devices, 'declare');
    tasks.$testRequest('mqtt.replay');
    try {
      const host = new MqttHost();
      await host.connect();
      expect(devices.isConnected).toBe(true);
      expect(declare).toHaveBeenCalledWith('devices/{deviceId}/telemetry');
      expect(mqttSubscribers.list()).toHaveLength(0);
      await devices.publish('devices/d-1/alarm', { data: 1 });
      await devices.drain();
      expect(got).toEqual([]);
      await host.close();
    } finally {
      tasks.$testReset();
    }
  });
});
