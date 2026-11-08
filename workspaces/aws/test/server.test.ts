import { describe } from 'vitest';
import { mqttSuite } from '@leyyo/mqtt/testing';
import { MqttAws, MqttAwsAuthItems, type MqttAwsAuth } from '@leyyo/mqtt-aws';

// The client of aws-crt against a server when MQTT_AWS_ENDPOINT is set; skipped otherwise. With
// MQTT_AWS_AUTH=none, MQTT_AWS_PORT=1883 and MQTT_AWS_USERNAME / MQTT_AWS_PASSWORD it runs against a
// plain MQTT 5 server (`my-mosquitto`); AWS IoT itself needs an account.
const env = process.env;
const endpoint = env['MQTT_AWS_ENDPOINT'];
const auth = MqttAwsAuthItems.find((a) => a === env['MQTT_AWS_AUTH']) satisfies
  MqttAwsAuth | undefined;

describe.skipIf(endpoint === undefined)('[2] aws-crt on a server', () => {
  mqttSuite(2, async (prefix) => {
    const port = env['MQTT_AWS_PORT'];
    const mqtt = MqttAws.create(prefix)
      .configure({
        endpoint: endpoint ?? '',
        auth,
        port: port === undefined ? undefined : Number(port),
        username: env['MQTT_AWS_USERNAME'],
        password: env['MQTT_AWS_PASSWORD'],
      })
      .native({ disableMetrics: true })
      .attach();
    await mqtt.connect();
    return { mqtt };
  });
});
