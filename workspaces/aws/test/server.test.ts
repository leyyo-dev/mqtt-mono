import { describe } from 'vitest';
import { mqttSuite } from '@leyyo/mqtt/testing';
import { AwsIotMqtt } from '@leyyo/mqtt-aws';

// The client of aws-crt against a plain MQTT 5 server when MQTT_URL is set (e.g.
// `mqtt://localhost:1883` of a Mosquitto); skipped otherwise. AWS IoT itself needs an account.
const url = process.env['MQTT_URL'];

describe.skipIf(url === undefined)('[2] aws-crt on a server', () => {
  mqttSuite(2, async (prefix) => {
    const { hostname, port } = new URL(url ?? 'mqtt://localhost');
    const mqtt = AwsIotMqtt.create(prefix)
      .aws({ hostName: hostname, port: Number(port || '1883'), disableMetrics: true })
      .attach();
    await mqtt.connect();
    return { mqtt };
  });
});
