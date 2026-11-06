import { mqttSuite, MemoryMqtt } from '@leyyo/mqtt/testing';

mqttSuite(2, async (prefix) => {
  const mqtt = MemoryMqtt.create(prefix).attach();
  await mqtt.connect();
  return { mqtt };
});
