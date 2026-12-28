import { Config, Field } from '@leyyo/core';
import type { CloudEventsMode } from '../cloud-events-mode.ts';
import { FQN } from '../leyyo/namespace.ts';

/** The FQN of `MqttConfig`. */
export const MQTT_CONFIG = FQN.of('MqttConfig');

/**
 * The settings of every MQTT connection of the process, `MQTT_*`: operations force an open or hold
 * the subscribers back without code. Each wins over the same key of a connection's own config
 * (`MQTT_JS_EAGER`, `MQTT_JS_LISTENERS`) and over its `.configure(...)`.
 */
@Config(MQTT_CONFIG, { prefix: 'MQTT' })
export class MqttConfig {
  /**
   * `MQTT_EAGER`: every connection opens at start, also one without subscribers; when unset each
   * connection's own `eager` decides (off by default: a connection without subscribers opens on
   * its first publish).
   */
  @Field('boolean | undefined')
  eager: boolean | undefined;
  /**
   * `MQTT_LISTENERS`: `off` holds the subscribers of every connection back at start (web pods of
   * an image whose worker pods take the messages); `mqttSubscribers.start(...)` starts them. When
   * unset each connection's own `listeners` decides (on by default).
   */
  @Field('boolean | undefined')
  listeners: boolean | undefined;
  /**
   * `MQTT_CLOUD_EVENTS`: how every connection writes its messages as CloudEvents (`off`, `binary`,
   * `structured`); wins over a connection's own `cloudEvents`. A subscriber reads every mode.
   */
  @Field('leyyo.mqtt.CloudEventsMode | undefined')
  cloudEvents: CloudEventsMode | undefined;
}
