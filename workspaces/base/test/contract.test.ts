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
  // The contract opens every connection at bootstrap: the memory connection is eager by default;
  // `lazy` tests the open on the first use (dsr.3.8), the tests of lazy.test.ts what is the area's
  // own.
  setup: (name) => FlakyMqtt.flaky(name).configure({}),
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
      ? new MqttUnavailableError({ connection: mqtt.name, driver: mqtt.tech, op: 'connect' })
      : undefined;
  },
  drop: (connection, isDropped) => {
    (connection as FlakyMqtt).isDropped = isDropped;
  },
  infra: true,
  lazy: {
    setup: (name) => FlakyMqtt.flaky(name).configure({ eager: false }),
    native: (connection) => (connection as FlakyMqtt).native,
    hold: (connection) => {
      let release = (): void => undefined;
      (connection as FlakyMqtt).openGate = new Promise((resolve) => {
        release = resolve;
      });
      return () => {
        release();
      };
    },
  },
  reset: () => {
    connections.$testReset();
    mqttMetrics.$testReset(); // forgets its metrics; they are created again at their first use
  },
});
