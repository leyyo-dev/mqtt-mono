import { describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
import { errorTexts } from '@leyyo/core';
import {
  MqttAuthenticationError,
  MqttFormatItems,
  MqttMessageTooLargeError,
  MqttPublishRefusedError,
  MqttQuotaError,
  MqttSubscriptionRefusedError,
  MqttTimeoutError,
  MqttUnavailableError,
} from '@leyyo/mqtt';
import en from '../src/assets/i18n/en.json' with { type: 'json' };

// Every exported literal value and error class has an en text (the leyyo `txt` rule).
const texts = en as Record<string, Record<string, string> | undefined>;

describe('en texts', () => {
  test('[mqtt-t142] every error class has a text', () => {
    const errors = texts['leyyo.mqtt.error'] ?? {};
    for (const cls of [
      MqttMessageTooLargeError,
      MqttPublishRefusedError,
      MqttSubscriptionRefusedError,
      MqttUnavailableError,
      MqttQuotaError,
      MqttTimeoutError,
      MqttAuthenticationError,
    ]) {
      assert.equal(typeof errors[cls.name], 'string', cls.name);
    }
  });

  test('[mqtt-t143] every format has a text', () => {
    const formats = texts['leyyo.mqtt.MqttFormat'] ?? {};
    for (const format of MqttFormatItems) {
      assert.equal(typeof formats[format], 'string', format);
    }
  });

  test('[mqtt-t382] a refused subscription answers a caller with no connection, driver or topic filter, while the service reads them', () => {
    const error = new MqttSubscriptionRefusedError({
      connection: 'main',
      driver: 'mqtt-js',
      filter: 'devices/+/state',
      reasonCode: 135,
    });
    assert.equal(error.params['filter'], 'devices/+/state');
    assert.equal(error.params['connection'], 'main');
    assert.ok(error.message.includes('devices/+/state'));
    const json = error.toPublicJSON();
    assert.deepEqual(json.params, { reasonCode: 135 });
    assert.equal(json.message, 'MQTT refused the subscription to the topic filter');
    assert.equal(errorTexts.localize(error), json.message);
  });

  test('[mqtt-t383] every error class of the package keeps the connection, driver, topic and filter out of an answer', () => {
    const params = {
      connection: 'main',
      driver: 'mqtt-js',
      topic: 'devices/7/state',
      filter: 'devices/+/state',
      op: 'publish',
      bytes: 9000,
      limitBytes: 8000,
    };
    for (const cls of [
      MqttAuthenticationError,
      MqttMessageTooLargeError,
      MqttPublishRefusedError,
      MqttQuotaError,
      MqttSubscriptionRefusedError,
      MqttTimeoutError,
      MqttUnavailableError,
    ]) {
      const error = new cls(params);
      assert.deepEqual(
        error.toPublicJSON().params,
        { op: 'publish', bytes: 9000, limitBytes: 8000 },
        cls.name,
      );
      assert.equal(error.params['topic'], 'devices/7/state', cls.name);
      const message = errorTexts.localize(error);
      for (const value of ['main', 'mqtt-js', 'devices/']) {
        assert.ok(!message.includes(value), `${cls.name}: ${message}`);
      }
      // A dropped name leaves a sentence that still reads: no double space, no dangling word.
      assert.doesNotMatch(
        message,
        / {2}|\b(of|on|to|the) (of|on|is|has|within)\b|\b(of|to)$/,
        cls.name,
      );
    }
    assert.equal(
      errorTexts.localize(new MqttMessageTooLargeError(params)),
      'MQTT refused a message of 9000 bytes: the limit is 8000 bytes',
    );
  });
});
