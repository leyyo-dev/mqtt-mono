import { afterEach, describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
import { callDeadline, config, container, logger, testResets } from '@leyyo/core';
import { testMatch, testTool } from '@leyyo/core/testing';
import {
  MqttPublisher,
  mqttMetrics,
  mqtts,
  PublishTopic,
  publishedTopic,
  type MqttWireIncoming,
  type PublishTopicOptions,
} from '@leyyo/mqtt';
import { MqttMemory, mqttTesting } from '@leyyo/mqtt/testing';

@MqttPublisher({ mqtt: 'main' })
class ReportPublisher {
  @PublishTopic('reports/{reportId}/asked')
  ask(data: unknown, options: PublishTopicOptions): Promise<void> {
    return publishedTopic(data, options);
  }
}

afterEach(async () => {
  mqttMetrics.$testReset();
  mqtts.$testReset();
  logger.$testReset();
  config.$testReset();
  await testResets.$testRun();
});

/** A connected memory MQTT connection. */
async function open(): Promise<MqttMemory> {
  const mqtt = MqttMemory.create('main').configure({}).attach();
  await mqtt.connect();
  return mqtt;
}

/** Hands the connection a message as a device would send it, past the publisher's checks. */
function receive(mqtt: MqttMemory, headers: Record<string, string>): Promise<void> {
  const wire: MqttWireIncoming = {
    topic: 'reports/r1/asked',
    payload: Buffer.from('1'),
    qos: 1,
    isRetained: false,
    isDuplicate: false,
    headers,
  };
  return (mqtt as unknown as { receive(w: MqttWireIncoming): Promise<void> }).receive(wire);
}

describe('deadline of a message', () => {
  test('[mqtt-t294] a message past its deadline is counted as expired, without a duration, and warned about', async () => {
    mqttTesting.loadConfig();
    const infra = testTool.infra();
    const mqtt = await open();
    const lines = logger.$testCapture();
    let calls = 0;
    await mqtt.subscribe({
      filters: 'reports/+/asked',
      handler: () => {
        calls++;
        return Promise.resolve();
      },
    });
    await mqtt.publish('reports/r1/asked', { data: 1, deadline: Date.now() - 5 });
    await mqtt.drain();
    assert.equal(calls, 0);
    const counted = (infra.metrics.get('mqtt_messages_received_total')?.calls ?? []).map(
      (c) => c.labels,
    );
    testMatch.same(counted, [{ connection: 'main', filter: 'reports/+/asked', result: 'expired' }]);
    assert.equal(infra.metrics.get('mqtt_message_duration_seconds'), undefined);
    const warned = lines.filter(
      (l) => l.message === 'an MQTT message past its deadline is not handled',
    );
    assert.equal(warned.length, 1);
    assert.equal(warned[0]?.level, 'warn');
    await mqtt.close();
  });

  test('[mqtt-t295] a deadline a device wrote in any case is read; one that is no time is ignored and the message handled', async () => {
    const mqtt = await open();
    const lefts: (number | undefined)[] = [];
    await mqtt.subscribe({
      filters: 'reports/+/asked',
      handler: () => {
        lefts.push(callDeadline.remainingMs);
        return Promise.resolve();
      },
    });
    await receive(mqtt, { deadline: 'tomorrow' });
    await receive(mqtt, { deadline: '2026-12-19 10:15:00' });
    await receive(mqtt, { deadline: '2000-01-01T00:00:00Z' });
    await receive(mqtt, { deadline: new Date(Date.now() + 60_000).toISOString() });
    assert.equal(lefts.length, 3);
    assert.equal(lefts[0], undefined);
    assert.equal(lefts[1], undefined);
    assert.ok(lefts[2] !== undefined && lefts[2] > 0 && lefts[2] <= 60_000);
    await mqtt.close();
  });

  test('[mqtt-t296] @PublishTopic takes the deadline of a message from its call', async () => {
    const mqtt = await open();
    const at = Date.now() + 60_000;
    await container.get(ReportPublisher).ask(1, { params: { reportId: 'r1' }, deadline: at });
    await container.get(ReportPublisher).ask(2, { params: { reportId: 'r2' } });
    const [first] = mqtt.native.published.get('reports/r1/asked') ?? [];
    const [second] = mqtt.native.published.get('reports/r2/asked') ?? [];
    assert.equal(first?.headers['deadline'], new Date(at).toISOString());
    assert.equal(second !== undefined && 'deadline' in second.headers, false);
    await mqtt.close();
  });

  test('[mqtt-t298] a retained message past its deadline is not handled by a later subscriber', async () => {
    const mqtt = await open();
    await mqtt.publish('reports/r1/asked', {
      data: 1,
      retain: true,
      deadline: Date.now() + 40,
    });
    await new Promise((resolve) => setTimeout(resolve, 60));
    let calls = 0;
    await mqtt.subscribe({
      filters: 'reports/+/asked',
      handler: () => {
        calls++;
        return Promise.resolve();
      },
    });
    await mqtt.drain();
    assert.equal(calls, 0);
    await mqtt.close();
  });

  test('[mqtt-t302] a publish with a deadline on MQTT 5 gives the message the time left as its expiry in whole seconds, rounded up; none without a deadline', async () => {
    const mqtt = await open();
    const at = Date.now() + 30_000;
    await mqtt.publish('reports/r1/asked', { data: 1, deadline: at });
    await mqtt.publish('reports/r1/asked', { data: 2, deadline: new Date(Date.now() + 1200) });
    await mqtt.publish('reports/r1/asked', { data: 3 });
    const [timed, short, plain] = mqtt.native.published.get('reports/r1/asked') ?? [];
    // Rounded up: 30 s, or 31 when the clock moved on between the two reads.
    assert.ok(timed?.expirySeconds === 30 || timed?.expirySeconds === 31);
    assert.equal(short?.expirySeconds, 2);
    // The deadline still travels: the subscriber checks it too, on its own clock.
    assert.equal(timed.headers['deadline'], new Date(at).toISOString());
    assert.equal(plain !== undefined && 'expirySeconds' in plain, false);
    await mqtt.close();
  });

  test('[mqtt-t303] the expiry of a message is at least one second, also for a deadline that passed, and at most the four bytes of MQTT 5', async () => {
    const mqtt = await open();
    await mqtt.publish('reports/r1/asked', { data: 1, deadline: Date.now() + 5 });
    await mqtt.publish('reports/r1/asked', { data: 2, deadline: Date.now() - 60_000 });
    await mqtt.publish('reports/r1/asked', { data: 3, deadline: new Date('9999-01-01T00:00:00Z') });
    testMatch.same(
      (mqtt.native.published.get('reports/r1/asked') ?? []).map((m) => m.expirySeconds),
      [1, 1, 0xffff_ffff],
    );
    await mqtt.close();
  });

  test('[mqtt-t304] a CloudEvent with a deadline carries the expiry in both modes, and a retained message too', async () => {
    for (const cloudEvents of ['binary', 'structured'] as const) {
      const mqtt = MqttMemory.create(cloudEvents).configure({ cloudEvents }).attach();
      await mqtt.connect();
      await mqtt.publish('reports/r1/asked', {
        data: 1,
        retain: true,
        deadline: Date.now() + 9500,
      });
      const [sent] = mqtt.native.published.get('reports/r1/asked') ?? [];
      testMatch.like(sent, { expirySeconds: 10, retain: true });
      await mqtt.close();
    }
  });

  test('[mqtt-t305] on MQTT 3.1.1 a publish without a deadline has no expiry, and one with a deadline is still refused', async () => {
    const mqtt = MqttMemory.create('old').configure({ hasProperties: false }).attach();
    await mqtt.connect();
    await mqtt.publish('reports/r1/asked', { data: 1 });
    const [sent] = mqtt.native.published.get('reports/r1/asked') ?? [];
    assert.equal(sent !== undefined && 'expirySeconds' in sent, false);
    assert.equal(
      await testTool.rejectionCodeOf(
        mqtt.publish('reports/r1/asked', { data: 2, deadline: Date.now() + 30_000 }),
      ),
      'leyyo.mqtt.no-properties',
    );
    await mqtt.close();
  });
});
