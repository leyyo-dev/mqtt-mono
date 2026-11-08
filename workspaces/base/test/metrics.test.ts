import { afterEach, describe, expect, it } from 'vitest';
import { config, container } from '@leyyo/core';
import { MetricsService } from '@leyyo/app-infra';
import {
  MqttPublisher,
  mqttMetrics,
  mqtts,
  PublishTopic,
  publishedTopic,
  type PublishTopicOptions,
} from '@leyyo/mqtt';
import { MqttMemory } from '@leyyo/mqtt/testing';

@MqttPublisher({ mqtt: 'main' })
class MeteredPublisher {
  @PublishTopic('devices/{deviceId}/telemetry')
  send(data: unknown, options: PublishTopicOptions): Promise<void> {
    return publishedTopic(data, options);
  }
}

afterEach(() => {
  mqttMetrics.$testReset();
  mqtts.$testReset();
  config.$testReset();
});

describe('[12.1] metrics', () => {
  it('[12.1.1] messages are labelled by template and filter, never by the filled topic', async () => {
    config.load({ sources: [{ name: 'test', keys: () => [], get: () => undefined }] });
    const service = new MetricsService();
    mqttMetrics.attach(service);
    mqttMetrics.attach(service);
    const mqtt = MqttMemory.create('main').configure({}).attach();
    await mqtt.connect();
    let calls = 0;
    await mqtt.subscribe({
      filters: 'devices/+/telemetry',
      handler: () => {
        calls++;
        return calls === 1 ? Promise.reject(new Error('once')) : Promise.resolve();
      },
    });
    const publisher = container.get(MeteredPublisher);
    await publisher.send(1, { params: { deviceId: 'AB12' } });
    await publisher.send(2, { params: { deviceId: 'CD34' } });
    await mqtt.publish('devices/EF56/telemetry', { data: 'not json', format: 'text' });
    await mqtt.drain();
    const text = await service.render();
    expect(text).toContain(
      'mqtt_messages_published_total{connection="main",topic="devices/{deviceId}/telemetry"} 2',
    );
    expect(text).toContain('mqtt_messages_published_total{connection="main",topic="(direct)"} 1');
    for (const result of ['failed', 'ok', 'invalid']) {
      expect(text).toContain(
        `mqtt_messages_received_total{connection="main",filter="devices/+/telemetry",result="${result}"} 1`,
      );
    }
    expect(text).toContain(
      'mqtt_message_duration_seconds_count{connection="main",filter="devices/+/telemetry"} 2',
    );
    expect(text).not.toContain('AB12');
    await mqtt.close();
  });
});
