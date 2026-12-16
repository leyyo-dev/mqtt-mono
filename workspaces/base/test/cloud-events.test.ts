import { afterEach, describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
import { testMatch } from '@leyyo/core/testing';
import { mqtts, type CloudEventsMode, type MqttFormat, type MqttMessage } from '@leyyo/mqtt';
import { MqttMemory } from '@leyyo/mqtt/testing';

afterEach(() => {
  mqtts.$testReset();
});

/** A connected memory connection writing CloudEvents, and what its subscriber got. */
async function open(cloudEvents: CloudEventsMode, hasProperties: boolean, format: MqttFormat) {
  const mqtt = MqttMemory.create().configure({ cloudEvents, hasProperties }).attach();
  await mqtt.connect();
  const got: MqttMessage[] = [];
  await mqtt.subscribe({
    filters: 'devices/+/reading',
    format,
    handler: (m) => {
      got.push(m);
      return Promise.resolve();
    },
  });
  return { mqtt, got };
}

describe('CloudEvents on MQTT', () => {
  test('[mqtt-t282] binary mode writes the attributes as user properties; structured mode the event', async () => {
    const binary = await open('binary', true, 'json');
    await binary.mqtt.publish('devices/d-1/reading', {
      data: { celsius: 21 },
      dataVersion: 2,
      type: 'company.devices.Reading',
    });
    await binary.mqtt.drain();
    const [first] = binary.got;
    assert.ok(first !== undefined);
    testMatch.same([first.data, first.dataVersion], [{ celsius: 21 }, 2]);
    testMatch.same(
      [first.headers['specversion'], first.headers['type'], first.headers['dataversion']],
      ['1.0', 'company.devices.Reading', '2'],
    );
    await assert.rejects(
      binary.mqtt.publish('devices/d-1/reading', { data: 1, headers: { type: 'x' } }),
      testMatch.error({ code: 'leyyo.mqtt.reserved-header' }),
    );
    mqtts.$testReset();

    const structured = await open('structured', true, 'binary');
    await structured.mqtt.publish('devices/d-2/reading', {
      data: Buffer.from([1, 2, 3]),
      format: 'binary',
    });
    await structured.mqtt.drain();
    const [second] = structured.got;
    assert.ok(second !== undefined);
    testMatch.same([...(second.data as Buffer)], [1, 2, 3]);
    testMatch.same(
      [second.headers['type'], second.headers['datacontenttype']],
      ['devices/d-2/reading', 'application/octet-stream'],
    );
  });

  test('[mqtt-t283] MQTT 3.1.1 writes and reads structured events only', async () => {
    const old = await open('structured', false, 'text');
    await old.mqtt.publish('devices/d-3/reading', { data: 'warm', format: 'text', dataVersion: 3 });
    await old.mqtt.drain();
    testMatch.same(
      old.got.map((m) => [m.data, m.dataVersion]),
      [['warm', 3]],
    );
    mqtts.$testReset();
    const refused = await open('binary', false, 'json');
    await assert.rejects(
      refused.mqtt.publish('devices/d-4/reading', { data: 1 }),
      testMatch.error({ code: 'leyyo.mqtt.no-properties' }),
    );
  });
});
