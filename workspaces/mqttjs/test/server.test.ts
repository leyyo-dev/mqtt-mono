import { describe } from 'vitest';
import { mqttSuite } from '@leyyo/mqtt/testing';
import { MqttJs } from '@leyyo/mqtt-mqttjs';

// Runs against a real server on MQTT 5 when MQTT_URL is set (e.g. `mqtt://localhost:1883` of a
// Mosquitto or EMQX); skipped otherwise. Topics of a run carry a domain of their own.
const url = process.env['MQTT_URL'];

describe.skipIf(url === undefined)('[3] mqttjs on a server', () => {
  mqttSuite(3, async (prefix) => {
    const mqtt = MqttJs.create(prefix)
      .mqttjs({ url: url ?? '' })
      .attach();
    await mqtt.connect();
    return { mqtt };
  });
});
