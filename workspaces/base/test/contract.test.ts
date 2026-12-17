import { connections, type ConnectionDirection, type HookSet, Input, Output } from '@leyyo/core';
import {
  type MqttHook,
  MqttHost,
  mqttMetrics,
  mqtts,
  type MqttSettings,
  MqttSetup,
  MqttSubscriber,
  mqttSubscribers,
  MqttUnavailableError,
  OnTopic,
} from '@leyyo/mqtt';
import { MqttMemory, type MqttMemoryOptions } from '@leyyo/mqtt/testing';
import { dataSourceContractSuite } from '@leyyo/test/vitest';
import { FlakyMqtt } from './fixtures/flaky.ts';

/** What the subscriber of the `listen` part got. */
const audits: string[] = [];

/** A memory connection of a driver that only publishes. */
class SendOnlyMemory extends MqttMemory {
  static override direction: ConnectionDirection = 'outbound';

  static createSendOnly(name?: string): MqttSetup<SendOnlyMemory, MqttMemoryOptions> {
    return new MqttSetup<SendOnlyMemory, MqttMemoryOptions>(
      name,
      (settings, n, _library, hooks) => new SendOnlyMemory(n, settings, hooks),
      undefined,
    );
  }

  protected constructor(
    name: string,
    settings: MqttSettings<MqttMemoryOptions, MqttMemoryOptions>,
    hooks: HookSet<MqttHook> | undefined,
  ) {
    super(name, settings, hooks);
  }
}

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
  // Both start hooks, as the lifecycle runs them: the subscribers mount at `@OnServe`.
  host: () => {
    const host = new MqttHost();
    return {
      connect: async () => {
        await host.connect();
        await host.serve();
      },
      close: () => host.close(),
    };
  },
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
  listen: {
    define: (name) => {
      @MqttSubscriber({ mqtt: name })
      class AuditSubscriber {
        @OnTopic('audits/+/written')
        @Input('string')
        @Output('undefined')
        written(data: string): Promise<void> {
          audits.push(data);
          return Promise.resolve();
        }
      }
      return AuditSubscriber.name;
    },
    setup: (name, isListening) =>
      MqttMemory.create(name).configure({ listeners: isListening, eager: false }),
    deliver: async (connection) => {
      const mqtt = connection as MqttMemory;
      const before = audits.length;
      await mqtt.publish('audits/a-1/written', { data: 'checked' });
      await mqtt.drain();
      return audits.length > before;
    },
    start: (name) => mqttSubscribers.start(name),
    held: (name) => mqttSubscribers.held(name),
    running: () => mqttSubscribers.list().length,
    heldLine: 'subscribers held back',
    sendOnly: (name) => SendOnlyMemory.createSendOnly(name).configure({}),
    reset: async () => {
      await mqttSubscribers.stop();
      mqttSubscribers.$testReset();
    },
  },
  reset: () => {
    connections.$testReset();
    mqttMetrics.$testReset(); // forgets its metrics; they are created again at their first use
  },
});
