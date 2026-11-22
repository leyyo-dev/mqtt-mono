import { describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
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
});
