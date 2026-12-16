import { afterEach, describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
import { testMatch } from '@leyyo/core/testing';
import { config, connections, Container, Input, Output, testResets, token } from '@leyyo/core';
import type { MqttBase } from '@leyyo/mqtt';
import {
  MqttPublisher,
  mqtts,
  MqttSubscriber,
  mqttSubscribers,
  OnTopic,
  PublishTopic,
  publishedTopic,
  type PublishTopicOptions,
} from '@leyyo/mqtt';
import { MqttMemory, mqttTesting } from '@leyyo/mqtt/testing';

afterEach(async () => {
  await mqttSubscribers.stop();
  connections.$testReset();
  mqttSubscribers.$testReset();
  mqtts.$testReset();
  config.$testReset();
  await testResets.$testRun();
});

const DEVICES = token<MqttBase>('ref_test.Devices');

describe('connections named by a token or given as they are', () => {
  test('[mqtt-t279] mqtts.of takes a name, a DI token or the connection; anything else is refused', () => {
    mqttTesting.loadConfig();
    const main = MqttMemory.create().configure({}).attach();
    const devices = MqttMemory.create('devices').configure({}).attach();
    const container = new Container();
    container.provide(DEVICES, { useValue: devices });
    assert.equal(mqtts.of(), main);
    assert.equal(mqtts.of('devices'), devices);
    assert.equal(mqtts.of(DEVICES, container), devices);
    assert.equal(mqtts.of(devices), devices);
    const other = token<MqttBase>('ref_test.Other');
    container.provide(other, { useValue: { name: 'fake' } as unknown as MqttBase });
    assert.throws(
      () => mqtts.of(other, container),
      testMatch.error({ code: 'leyyo.mqtt.not-a-connection' }),
    );
    assert.throws(() => mqtts.of('nothing'), testMatch.error({ code: 'leyyo.mqtt.not-found' }));
  });

  test('[mqtt-t280] a subscriber and a publisher reach their connection through a token and as an object', async () => {
    mqttTesting.loadConfig();
    const devices = MqttMemory.create('devices').configure({}).attach();
    const got: unknown[] = [];
    @MqttSubscriber({ mqtt: DEVICES })
    class RefSubscriber {
      @OnTopic('ref/+/telemetry')
      @Input('leyyo.core.Integer')
      @Output('undefined')
      received(data: number): Promise<void> {
        got.push(data);
        return Promise.resolve();
      }
    }
    @MqttPublisher({ mqtt: devices })
    class RefPublisher {
      @PublishTopic('ref/{deviceId}/telemetry')
      send(data: number, options: PublishTopicOptions): Promise<void> {
        return publishedTopic(data, options);
      }
    }
    const container = new Container({ classes: [RefSubscriber, RefPublisher] });
    container.provide(DEVICES, { useValue: devices });
    // The host would prepare the subscribers of the global container, which has no DEVICES.
    await devices.connect();
    await mqttSubscribers.mount({ container, subscribers: [RefSubscriber] });
    await container.get(RefPublisher).send(7, { params: { deviceId: 'd-1' } });
    await devices.drain();
    testMatch.same(got, [7]);
  });
});
