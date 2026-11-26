import { MqttMemory } from '@leyyo/mqtt/testing';
import { mqttSuite } from '@leyyo/mqtt/testing/suite';

// A connection without user properties, as on MQTT 3.1.1.
mqttSuite(11, async (prefix) => {
  const mqtt = MqttMemory.create(prefix).configure({ hasProperties: false }).attach();
  await mqtt.connect();
  return { mqtt };
});
