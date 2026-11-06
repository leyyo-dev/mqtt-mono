import { describe, expect, it } from 'vitest';
import { mqttTopic } from '@leyyo/mqtt';

describe('[9.1] topics and filters', () => {
  it('[9.1.1] a topic has a kebab-case domain and segments that may hold ids', () => {
    for (const topic of ['devices/AB12/telemetry', 'orders/order-created', 'a/1', 'x/a.b:c']) {
      expect(() => {
        mqttTopic.assertTopic(topic);
      }, topic).not.toThrow();
    }
    for (const topic of ['devices', 'Devices/x', 'devices//x', 'devices/x/', '$SYS/x', 'a/b c']) {
      expect(() => {
        mqttTopic.assertTopic(topic);
      }, topic).toThrow(expect.objectContaining({ code: 'leyyo.mqtt.invalid-topic' }));
    }
  });

  it('[9.1.2] a filter takes + for a segment and # last', () => {
    for (const filter of ['devices/+/telemetry', 'alerts/#', 'a/+/+']) {
      expect(() => {
        mqttTopic.assertFilter(filter);
      }, filter).not.toThrow();
    }
    for (const filter of ['#', '+/x', 'alerts/#/x', 'alerts/a+', 'alerts/#x']) {
      expect(() => {
        mqttTopic.assertFilter(filter);
      }, filter).toThrow(expect.objectContaining({ code: 'leyyo.mqtt.invalid-filter' }));
    }
  });

  it('[9.1.3] matches + to one segment and # to the rest, its parent included', () => {
    expect(mqttTopic.matches('devices/+/telemetry', 'devices/d1/telemetry')).toBe(true);
    expect(mqttTopic.matches('devices/+/telemetry', 'devices/d1/x/telemetry')).toBe(false);
    expect(mqttTopic.matches('devices/+', 'devices')).toBe(false);
    expect(mqttTopic.matches('alerts/#', 'alerts/fire/floor-2')).toBe(true);
    expect(mqttTopic.matches('alerts/#', 'alerts')).toBe(true);
    expect(mqttTopic.matches('alerts/fire', 'alerts/fire/x')).toBe(false);
  });

  it('[9.1.4] fills the params of a template', () => {
    expect(mqttTopic.fill('devices/{deviceId}/commands', { deviceId: 'AB12' })).toBe(
      'devices/AB12/commands',
    );
    expect(mqttTopic.fill('devices/{n}/x', { n: 7 })).toBe('devices/7/x');
    expect(() => mqttTopic.fill('devices/{deviceId}/commands')).toThrow(
      expect.objectContaining({ code: 'leyyo.mqtt.missing-param' }),
    );
    for (const deviceId of ['a/b', '+', '#', '']) {
      expect(() => mqttTopic.fill('devices/{deviceId}/commands', { deviceId }), deviceId).toThrow(
        expect.objectContaining({ code: 'leyyo.mqtt.invalid-param' }),
      );
    }
  });
});
