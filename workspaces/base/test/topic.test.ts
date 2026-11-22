import { describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
import { testMatch } from '@leyyo/core/testing';
import { mqttTopic } from '@leyyo/mqtt';

describe('topics and filters', () => {
  test('[mqtt-t144] a topic has a kebab-case domain and segments that may hold ids', () => {
    for (const topic of ['devices/AB12/telemetry', 'orders/order-created', 'a/1', 'x/a.b:c']) {
      assert.doesNotThrow(() => {
        mqttTopic.assertTopic(topic);
      }, topic);
    }
    for (const topic of ['devices', 'Devices/x', 'devices//x', 'devices/x/', '$SYS/x', 'a/b c']) {
      assert.throws(
        () => {
          mqttTopic.assertTopic(topic);
        },
        testMatch.error({ code: 'leyyo.mqtt.invalid-topic' }),
        topic,
      );
    }
  });

  test('[mqtt-t145] a filter takes + for a segment and # last', () => {
    for (const filter of ['devices/+/telemetry', 'alerts/#', 'a/+/+']) {
      assert.doesNotThrow(() => {
        mqttTopic.assertFilter(filter);
      }, filter);
    }
    for (const filter of ['#', '+/x', 'alerts/#/x', 'alerts/a+', 'alerts/#x']) {
      assert.throws(
        () => {
          mqttTopic.assertFilter(filter);
        },
        testMatch.error({ code: 'leyyo.mqtt.invalid-filter' }),
        filter,
      );
    }
  });

  test('[mqtt-t146] matches + to one segment and # to the rest, its parent included', () => {
    assert.equal(mqttTopic.matches('devices/+/telemetry', 'devices/d1/telemetry'), true);
    assert.equal(mqttTopic.matches('devices/+/telemetry', 'devices/d1/x/telemetry'), false);
    assert.equal(mqttTopic.matches('devices/+', 'devices'), false);
    assert.equal(mqttTopic.matches('alerts/#', 'alerts/fire/floor-2'), true);
    assert.equal(mqttTopic.matches('alerts/#', 'alerts'), true);
    assert.equal(mqttTopic.matches('alerts/fire', 'alerts/fire/x'), false);
  });

  test('[mqtt-t147] fills the params of a template', () => {
    assert.equal(
      mqttTopic.fill('devices/{deviceId}/commands', { deviceId: 'AB12' }),
      'devices/AB12/commands',
    );
    assert.equal(mqttTopic.fill('devices/{n}/x', { n: 7 }), 'devices/7/x');
    assert.throws(
      () => mqttTopic.fill('devices/{deviceId}/commands'),
      testMatch.error({ code: 'leyyo.mqtt.missing-param' }),
    );
    for (const deviceId of ['a/b', '+', '#', '']) {
      assert.throws(
        () => mqttTopic.fill('devices/{deviceId}/commands', { deviceId }),
        testMatch.error({ code: 'leyyo.mqtt.invalid-param' }),
        deviceId,
      );
    }
  });
});
