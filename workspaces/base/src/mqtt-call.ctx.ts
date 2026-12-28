import { defineAslRules, type AslRuleSet } from '@leyyo/core';
import { FQN } from './leyyo/namespace.ts';

/**
 * What only an MQTT message knows about itself, next to `messaging` of `@leyyo/core` (whose
 * `destination` is the filter that matched, `devices/+/telemetry`). None is propagated.
 */
export interface MqttCallFields {
  /**
   * The topic it was published to, without the prefix; personal data, since it may name a device.
   * @see GDPR
   */
  readonly topic: string;
  /** The QoS it came with: 0, 1 or 2. */
  readonly qos: number;
  /** Whether the broker kept it and sends it to every new subscriber. */
  readonly isRetained: boolean;
  /** Whether the broker sends it again, after a lost acknowledgement. */
  readonly isDuplicate: boolean;
}

/**
 * The MQTT message of the running handler: `mqttCall.topic`, `mqttCall.qos`; set in the `event`
 * context the connection opens, read in the `mqtt` context of the handler within it.
 */
export const mqttCall: AslRuleSet<MqttCallFields> = defineAslRules<MqttCallFields>(
  FQN.of('MqttCall'),
  {
    topic: { type: 'leyyo.core.PlainText', kinds: ['event'], pii: true },
    qos: { type: 'leyyo.core.Integer', kinds: ['event'] },
    isRetained: { type: 'boolean', kinds: ['event'] },
    isDuplicate: { type: 'boolean', kinds: ['event'] },
  },
);
