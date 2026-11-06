import { afterAll, afterEach, beforeAll, describe, expect, it } from 'vitest';
import { config, DeveloperError, stereotypes } from '@leyyo/core';
import { MqttSubscriptionRefusedError, MqttUnavailableError, mqtts } from '@leyyo/mqtt';
import { AedesProvider } from '@leyyo/mqtt-aedes';
import { MqttJs } from '@leyyo/mqtt-mqttjs';

let url = '';
const broker = AedesProvider.create()
  .aedes({
    authorizeSubscribe: (_client, subscription, done) => {
      done(null, subscription.topic.startsWith('secret/') ? null : subscription);
    },
  })
  .broker({ port: 0, host: '127.0.0.1' })
  .attach();

beforeAll(async () => {
  const { port } = await broker.listen();
  url = `mqtt://127.0.0.1:${String(port)}`;
});

afterAll(async () => {
  await broker.close();
});

afterEach(() => {
  mqtts.$testReset();
  config.$testReset();
});

describe('[4.1] setup', () => {
  it('[4.1.1] the client does not exist before connecting', () => {
    const mqtt = MqttJs.create('early').attach();
    expect(mqtt.isConnected).toBe(false);
    expect(mqtt.hasProperties).toBe(true);
    expect(() => mqtt.native).toThrow(DeveloperError);
  });

  it('[4.1.2] connecting without a URL in code or MQTT_URL is a developer error', async () => {
    config.load({ sources: [{ name: 'test', keys: () => [], get: () => undefined }] });
    await expect(MqttJs.create('no-url').attach().connect()).rejects.toThrow(
      expect.objectContaining({ code: 'leyyo.mqtt.mqttjs.missing-url' }),
    );
  });

  it('[4.1.3] reads MQTT_URL, and fails when the first attempt fails', async () => {
    config.load({
      sources: [
        {
          name: 'test',
          keys: () => ['MQTT_URL'],
          get: (k) => (k === 'MQTT_URL' ? 'mqtt://127.0.0.1:1' : undefined),
        },
      ],
    });
    await expect(
      MqttJs.create('refused').mqttjs({ protocolVersion: 4 }).attach().connect(),
    ).rejects.toThrow(MqttUnavailableError);
  });

  it('[4.1.4] closing a connection that never opened does nothing', async () => {
    await expect(MqttJs.create('idle').attach().close()).resolves.toBeUndefined();
  });

  it('[4.1.5] an attached MQTT.js connection is an `mqtt:mqttjs`', () => {
    const mqtt = MqttJs.create('typed').attach();
    expect(stereotypes.of(mqtt)?.kind).toBe('mqtt');
    expect(stereotypes.of(mqtt)?.sub).toBe('mqttjs');
  });
});

describe('[4.2] the server', () => {
  it('[4.2.1] a refused subscription is a MqttSubscriptionRefusedError', async () => {
    const mqtt = MqttJs.create('refusing').mqttjs({ url, protocolVersion: 4 }).attach();
    await mqtt.connect();
    await expect(
      mqtt.subscribe({ filters: 'secret/keys', handler: () => Promise.resolve() }),
    ).rejects.toThrow(MqttSubscriptionRefusedError);
    await mqtt.close();
  });

  it('[4.2.2] a message is acknowledged once its handler ran', async () => {
    const mqtt = MqttJs.create('acking').mqttjs({ url, protocolVersion: 4 }).attach();
    await mqtt.connect();
    const events: string[] = [];
    broker.native.on('ack', () => events.push('ack'));
    await mqtt.subscribe({
      filters: 'orders/order-created',
      handler: async () => {
        await new Promise((resolve) => setTimeout(resolve, 30));
        events.push('handled');
      },
    });
    await new Promise<void>((resolve) => {
      broker.native.publish(
        {
          cmd: 'publish',
          topic: 'orders/order-created',
          payload: '1',
          qos: 1,
          retain: false,
          dup: false,
        },
        () => {
          resolve();
        },
      );
    });
    const end = Date.now() + 2000;
    while (events.length < 2 && Date.now() < end) {
      await new Promise((resolve) => setTimeout(resolve, 10));
    }
    expect(events).toEqual(['handled', 'ack']);
    await mqtt.close();
  });
});
