import { afterEach, describe, expect, it } from 'vitest';
import { logger, messaging } from '@leyyo/core';
import { mqtts } from '@leyyo/mqtt';
import { MemoryMqtt } from '@leyyo/mqtt/testing';

afterEach(() => {
  mqtts.$testReset();
  logger.$testReset();
});

/** A connected memory MQTT connection. */
async function open(prefix?: string): Promise<MemoryMqtt> {
  const setup = MemoryMqtt.create();
  const mqtt = (prefix === undefined ? setup : setup.mqtt({ prefix })).attach();
  await mqtt.connect();
  return mqtt;
}

describe('[5.1] prefix', () => {
  it('[5.1.1] the prefix is on the wire, never in the received topic', async () => {
    const mqtt = await open('dev');
    const got: string[] = [];
    await mqtt.subscribe({
      filters: 'orders/+',
      handler: (m) => {
        got.push(m.topic);
        return Promise.resolve();
      },
    });
    await mqtt.publish('orders/order-created', { data: 1 });
    await mqtt.drain();
    expect([...mqtt.native.published.keys()]).toEqual(['dev/orders/order-created']);
    expect(got).toEqual(['orders/order-created']);
  });
});

describe('[5.2] delivery', () => {
  it('[5.2.1] a message matched by two filters of one subscription comes once', async () => {
    const mqtt = await open();
    let count = 0;
    await mqtt.subscribe({
      filters: ['orders/order-created', 'orders/#'],
      handler: () => {
        count++;
        return Promise.resolve();
      },
    });
    await mqtt.publish('orders/order-created', { data: 1 });
    await mqtt.drain();
    expect(count).toBe(1);
  });

  it('[5.2.2] a failing handler and an unreadable payload are logged', async () => {
    const mqtt = await open();
    const lines = logger.$testCapture();
    await mqtt.subscribe({
      filters: 'orders/order-created',
      handler: () => Promise.reject(new Error('broken')),
    });
    await mqtt.publish('orders/order-created', { data: 1 });
    await mqtt.publish('orders/order-created', { data: 'not json', format: 'text' });
    await mqtt.drain();
    expect(lines.map((l) => l.message)).toEqual([
      'an MQTT message could not be handled',
      'an MQTT payload could not be read',
    ]);
  });

  it('[5.2.3] close waits for the messages already received', async () => {
    const mqtt = await open();
    const done: number[] = [];
    await mqtt.subscribe<number>({
      filters: 'orders/order-created',
      handler: async (m) => {
        await new Promise((resolve) => setTimeout(resolve, 20));
        done.push(m.data);
      },
    });
    await mqtt.publish('orders/order-created', { data: 1 });
    await mqtt.close();
    expect(done).toEqual([1]);
  });

  it('[5.2.4] a shared subscription has its group on the wire and in messaging', async () => {
    const mqtt = await open('dev');
    const groups: (string | undefined)[] = [];
    const sub = await mqtt.subscribe({
      filters: 'devices/+/telemetry',
      group: 'telemetry-writer',
      handler: () => {
        groups.push(messaging.group);
        return Promise.resolve();
      },
    });
    await mqtt.publish('devices/d1/telemetry', { data: 1 });
    await mqtt.drain();
    expect(sub.group).toBe('telemetry-writer');
    expect(groups).toEqual(['telemetry-writer']);
    await expect(
      mqtt.subscribe({ filters: 'x/y', group: 'Bad Group', handler: () => Promise.resolve() }),
    ).rejects.toThrow(expect.objectContaining({ code: 'leyyo.mqtt.invalid-group' }));
  });
  it('[5.2.5] on MQTT 5 a message goes only to the subscriptions it names', async () => {
    const mqtt = await open();
    const old: string[] = [];
    const late: string[] = [];
    await mqtt.subscribe<string>({
      filters: 'settings/+',
      format: 'text',
      handler: (m) => {
        old.push(m.data);
        return Promise.resolve();
      },
    });
    await mqtt.publish('settings/level', { data: 'debug', format: 'text', retain: true });
    await mqtt.subscribe<string>({
      filters: 'settings/#',
      format: 'text',
      handler: (m) => {
        late.push(m.data);
        return Promise.resolve();
      },
    });
    await mqtt.drain();
    // The retained copy goes to the new subscription only, not again to the first one.
    expect(old).toEqual(['debug']);
    expect(late).toEqual(['debug']);
  });
});

describe('[5.3] publishing', () => {
  it('[5.3.1] writes the content type, QoS, retain flag and headers', async () => {
    const mqtt = await open();
    await mqtt.publish('orders/order-created', { data: { id: 1 }, qos: 2, retain: true });
    const [sent] = mqtt.native.published.get('orders/order-created') ?? [];
    expect(sent).toMatchObject({ qos: 2, retain: true, contentType: 'application/json' });
    expect(sent?.headers['data-version']).toBe('1');
    expect(mqtt.native.retained.has('orders/order-created')).toBe(true);
  });

  it('[5.3.2] refuses a data version that is not a positive integer', async () => {
    const mqtt = await open();
    await expect(mqtt.publish('orders/order-created', { data: 1, dataVersion: 0 })).rejects.toThrow(
      expect.objectContaining({ code: 'leyyo.mqtt.invalid-data-version' }),
    );
  });
});
