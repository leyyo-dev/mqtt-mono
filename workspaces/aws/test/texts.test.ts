import { describe, expect, it } from 'vitest';
import { MqttAwsAuthItems } from '@leyyo/mqtt-aws';
import en from '../src/assets/i18n/en.json' with { type: 'json' };

// Every exported literal value has an en text (the leyyo `txt` rule).
const texts = en as Record<string, Record<string, string> | undefined>;

describe('[4.1] en texts', () => {
  it('[4.1.1] every auth has a text', () => {
    const auths = texts['leyyo.mqtt.aws.MqttAwsAuth'] ?? {};
    for (const auth of MqttAwsAuthItems) {
      expect(auths[auth], auth).toBeTypeOf('string');
    }
  });
});
