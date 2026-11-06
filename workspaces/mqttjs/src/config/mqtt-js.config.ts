import { Config, Field, Secret } from '@leyyo/core';

/**
 * Settings of the MQTT.js connection (`MQTT_*`). The URL and the credentials may also be given in
 * code through `.mqttjs({ url, username, password })`; a second connection reads its own section
 * (`forkConfig`) and passes it there.
 */
@Config('leyyo.mqtt.mqttjs.MqttJsConfig', { prefix: 'MQTT' })
export class MqttJsConfig {
  /** The server: `mqtt://`, `mqtts://`, `ws://` or `wss://` with host and port (`MQTT_URL`). */
  @Field('text | undefined') url: string | undefined;

  /** The user name (`MQTT_USERNAME`). */
  @Field('text | undefined') username: string | undefined;

  /** The password (`MQTT_PASSWORD`). */
  @Field('text | undefined') @Secret() password: string | undefined;
}
