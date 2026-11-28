import { MqttMemory } from '@leyyo/mqtt/testing';
import { mqttSuite } from '@leyyo/mqtt-testing';

mqttSuite(2, async (prefix) => {
  const mqtt = MqttMemory.create(prefix).configure({}).attach();
  await mqtt.connect();
  return { mqtt };
});
