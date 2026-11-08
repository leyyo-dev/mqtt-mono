import { describe } from 'vitest';
import { mqttSuite } from '@leyyo/mqtt/testing';
import { MqttJs } from '@leyyo/mqtt-js';

// Runs against a real server on MQTT 5 when MQTT_JS_URL is set (e.g. `mqtt://127.0.0.1:1883` of
// `my-mosquitto`, with MQTT_JS_USERNAME and MQTT_JS_PASSWORD); skipped otherwise. Topics of a run
// carry a domain of their own.
const url = process.env['MQTT_JS_URL'];

describe.skipIf(url === undefined)('[3] mqtt.js on a server', () => {
  mqttSuite(3, async (prefix) => {
    const mqtt = MqttJs.create(prefix)
      .configure({
        url: url ?? '',
        username: process.env['MQTT_JS_USERNAME'],
        password: process.env['MQTT_JS_PASSWORD'],
      })
      .attach();
    await mqtt.connect();
    return { mqtt };
  });
});
