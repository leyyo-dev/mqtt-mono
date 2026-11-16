import { afterEach, describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
import { config, container, testResets, type MetricLabels } from '@leyyo/core';
import { testTool, type RecordingInfra } from '@leyyo/core/testing';
import {
  MqttPublisher,
  mqttMetrics,
  mqtts,
  PublishTopic,
  publishedTopic,
  type PublishTopicOptions,
} from '@leyyo/mqtt';
import { MqttMemory, mqttTesting } from '@leyyo/mqtt/testing';

@MqttPublisher({ mqtt: 'main' })
class MeteredPublisher {
  @PublishTopic('devices/{deviceId}/telemetry')
  send(data: unknown, options: PublishTopicOptions): Promise<void> {
    return publishedTopic(data, options);
  }
}

afterEach(async () => {
  mqttMetrics.$testReset();
  mqtts.$testReset();
  config.$testReset();
  await testResets.$testRun();
});

/** The sum of what `name` measured under exactly `labels`, and how many measurements it took. */
function measured(
  infra: RecordingInfra,
  name: string,
  labels: MetricLabels,
): { sum: number; count: number } {
  const calls = (infra.metrics.get(name)?.calls ?? []).filter(
    (c) =>
      Object.keys(c.labels).length === Object.keys(labels).length &&
      Object.entries(labels).every(([k, v]) => c.labels[k] === v),
  );
  return { sum: calls.reduce((total, c) => total + c.value, 0), count: calls.length };
}

describe('[12.1] metrics', () => {
  test('[12.1.1] messages are labelled by template and filter, never by the filled topic', async () => {
    mqttTesting.loadConfig();
    const infra = testTool.infra();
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
    assert.equal(
      measured(infra, 'mqtt_messages_published_total', {
        connection: 'main',
        topic: 'devices/{deviceId}/telemetry',
      }).sum,
      2,
    );
    assert.equal(
      measured(infra, 'mqtt_messages_published_total', { connection: 'main', topic: '(direct)' })
        .sum,
      1,
    );
    const filter = 'devices/+/telemetry';
    for (const result of ['failed', 'ok', 'invalid']) {
      assert.equal(
        measured(infra, 'mqtt_messages_received_total', { connection: 'main', filter, result }).sum,
        1,
      );
    }
    assert.equal(
      measured(infra, 'mqtt_message_duration_seconds', { connection: 'main', filter }).count,
      2,
    );
    const labelValues = [...infra.metrics.values()].flatMap((m) =>
      m.calls.flatMap((c) => Object.values(c.labels)),
    );
    assert.ok(labelValues.every((v) => !v.includes('AB12')));
    await mqtt.close();
  });
});
