import { defineAslRules, type AslRuleSet } from '@leyyo/core';
import { FQN } from './fqn.ts';

/**
 * What only an MQTT message knows about itself, next to `messaging` of `@leyyo/core` (whose
 * `destination` is the filter that matched, `devices/+/telemetry`). None is propagated.
 */
export interface MqttCallFields {
  /** The topic it was published to, without the prefix; personal data, since it may name a device. */
  readonly topic: string;
  /** The QoS it came with: 0, 1 or 2. */
  readonly qos: number;
  /** Whether the broker kept it and sends it to every new subscriber. */
  readonly isRetained: boolean;
  /** Whether the broker sends it again, after a lost acknowledgement. */
  readonly isDuplicate: boolean;
}

/** The MQTT message of the running `event` context: `mqttCall.topic`, `mqttCall.qos`. */
export const mqttCall: AslRuleSet<MqttCallFields> = defineAslRules<MqttCallFields>(
  FQN.of('MqttCall'),
  {
    topic: { type: 'text', kinds: ['event'], pii: true },
    qos: { type: 'integer', kinds: ['event'] },
    isRetained: { type: 'boolean', kinds: ['event'] },
    isDuplicate: { type: 'boolean', kinds: ['event'] },
  },
);
