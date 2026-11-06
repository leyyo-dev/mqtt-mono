import { describe, expect, it } from 'vitest';
import {
  MqttFormatItems,
  MqttMessageTooLargeError,
  MqttPublishRefusedError,
  MqttSubscriptionRefusedError,
  MqttUnavailableError,
} from '@leyyo/mqtt';
import en from '../src/assets/i18n/en.json' with { type: 'json' };

// Every exported literal value and error class has an en text (the leyyo `txt` rule).
const texts = en as Record<string, Record<string, string> | undefined>;

describe('[4.1] en texts', () => {
  it('[4.1.1] every error class has a text', () => {
    const errors = texts['leyyo.mqtt.error'] ?? {};
    for (const cls of [
      MqttMessageTooLargeError,
      MqttPublishRefusedError,
      MqttSubscriptionRefusedError,
      MqttUnavailableError,
    ]) {
      expect(errors[cls.name], cls.name).toBeTypeOf('string');
    }
  });

  it('[4.1.2] every format has a text', () => {
    const formats = texts['leyyo.mqtt.MqttFormat'] ?? {};
    for (const format of MqttFormatItems) {
      expect(formats[format], format).toBeTypeOf('string');
    }
  });
});
