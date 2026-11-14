import { connections } from '@leyyo/core';
import '@leyyo/app-infra';
import { health, metrics, MetricsService } from '@leyyo/app-infra';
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
      ? new MqttUnavailableError({ mqtt: mqtt.name, op: 'connect' })
      : undefined;
  },
  health,
  metrics: {
    service: () => new MetricsService(),
    attach: (service) => {
      mqttMetrics.attach(service);
    },
    render: (service) => service.render(),
  },
  reset: () => {
    connections.$testReset();
    health.$testReset();
    mqttMetrics.$testReset();
    // The host attaches the metrics to the service of the process; a new attach needs it empty.
    metrics.registry.clear();
  },
});
