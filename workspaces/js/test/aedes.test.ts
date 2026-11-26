import { describe } from 'vitest';
import { mqttSuite } from '@leyyo/mqtt/testing/suite';
import { AedesProvider } from '@leyyo/mqtt-aedes';
import { MqttJs } from '@leyyo/mqtt-js';

// Against an Aedes broker in the test process, which speaks MQTT 3.1.1: no headers travel.
describe('mqtt.js on aedes', () => {
  mqttSuite(2, async (prefix) => {
    const broker = AedesProvider.create().broker({ port: 0, host: '127.0.0.1' }).attach();
    const { port } = await broker.listen();
    const mqtt = MqttJs.create(prefix)
      .configure({ url: `mqtt://127.0.0.1:${String(port)}`, protocolVersion: 4 })
      .attach();
    await mqtt.connect();
    return { mqtt, dispose: () => broker.close() };
  });
});
