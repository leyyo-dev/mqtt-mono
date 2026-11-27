import { connections } from '@leyyo/core';
import { MqttHost, mqttMetrics, mqtts, MqttUnavailableError } from '@leyyo/mqtt';
import { MqttMemory } from '@leyyo/mqtt/testing';
import { dataSourceContractSuite } from '@leyyo/test/vitest';
import { FlakyMqtt } from './fixtures/flaky.ts';

/** A filter of its own for every operation, so a connection tried again subscribes anew. */
let operations = 0;

dataSourceContractSuite(15, {
  area: 'mqtt',
  tech: 'memory',
  pool: mqtts,
  // The contract opens every connection at bootstrap: eager, as before connections opened on
  // their first use (broker-308); the lazy open is covered by mqtt-t199 and the tests after it.
  setup: (name) => FlakyMqtt.flaky(name).configure({ eager: true }),
  bare: (name) => MqttMemory.create(name),
  host: () => new MqttHost(),
  // A message published and received, so both the counters and the durations are measured.
  operate: async (connection) => {
    // Every connection of the suite comes from `setup`, so it is a FlakyMqtt.
    const mqtt = connection as FlakyMqtt;
    operations++;
    const topic = `contracts/c${String(operations)}/checked`;
    await mqtt.subscribe({ filters: topic, handler: () => Promise.resolve() });
    await mqtt.publish(topic, { data: operations });
    await mqtt.drain();
  },
  unavailable: MqttUnavailableError,
  failOpen: (connection, isFailing) => {
    const mqtt = connection as FlakyMqtt;
    mqtt.failOpen = isFailing
      ? new MqttUnavailableError({ mqtt: mqtt.name, op: 'connect' })
      : undefined;
  },
  drop: (connection, isDropped) => {
    (connection as FlakyMqtt).isDropped = isDropped;
  },
  infra: true,
  reset: () => {
    connections.$testReset();
    mqttMetrics.$testReset(); // forgets its metrics; they are created again at their first use
  },
});
