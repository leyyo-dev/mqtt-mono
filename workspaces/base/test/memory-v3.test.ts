import { mqttSuite, MemoryMqtt } from '@leyyo/mqtt/testing';

// A connection without user properties, as on MQTT 3.1.1.
mqttSuite(11, async (prefix) => {
  const mqtt = MemoryMqtt.create(prefix).memory({ hasProperties: false }).attach();
  await mqtt.connect();
  return { mqtt };
});
