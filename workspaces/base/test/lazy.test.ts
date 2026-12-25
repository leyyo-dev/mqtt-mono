import { afterEach, describe, test, vi } from 'vitest';
import { strict as assert } from 'node:assert';
import {
  Config,
  ConfigLoadError,
  config,
  connections,
  Field,
  type HookSet,
  testResets,
} from '@leyyo/core';
import { testMatch, testTool } from '@leyyo/core/testing';
import {
  MqttBrokerProvider,
  type MqttHook,
  MqttHost,
  type MqttOptions,
  type MqttSettings,
  MqttSetup,
  mqtts,
  mqttSubscribers,
  MqttUnavailableError,
} from '@leyyo/mqtt';
import { MqttMemory, type MqttMemoryOptions } from '@leyyo/mqtt/testing';
import { FlakyMqtt } from './fixtures/flaky.ts';

/** Runs both start hooks of the host, as the lifecycle does (`@OnBootstrap`, then `@OnServe`). */
async function startHost(host: MqttHost): Promise<void> {
  await host.connect();
  await host.serve();
}

afterEach(async () => {
  await reset();
});

/** Back to a process without connections, subscribers or config. */
async function reset(): Promise<void> {
  vi.useRealTimers();
  await mqttSubscribers.stop();
  connections.$testReset();
  mqttSubscribers.$testReset();
  mqtts.$testReset();
  config.$testReset();
  await testResets.$testRun();
}

@Config('mqtt.test.LazyMemoryConfig', { prefix: 'MQTT_LAZY_MEMORY', onDemand: true })
class LazyMemoryConfig implements MqttOptions {
  @Field('leyyo.core.Integer')
  maxPending!: number;
}

/** A memory connection that reads `MQTT_LAZY_MEMORY_*`, like a driver with a config class. */
class LazyMemory extends MqttMemory {
  static createLazy(name?: string): MqttSetup<LazyMemory, MqttMemoryOptions> {
    return new MqttSetup<LazyMemory, MqttMemoryOptions>(
      name,
      (settings, n, _library, hooks) => new LazyMemory(n, settings, hooks),
      LazyMemoryConfig,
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

describe('connections opened on their first use', () => {
  test('[mqtt-t200] a wrong config still stops the start of a connection that would open later; the embedded broker is inbound', async () => {
    config.load({ sources: [testTool.source({ MQTT_LAZY_MEMORY_MAX_PENDING: 'many' })] });
    const lazy = LazyMemory.createLazy().configure(LazyMemoryConfig).attach();
    await assert.rejects(startHost(new MqttHost()), ConfigLoadError);
    assert.equal(lazy.isConnected, false);
    // An MQTT broker in the process (Aedes) takes clients: it always listens at start.
    assert.equal(MqttBrokerProvider.direction, 'inbound');
  });

  test('[mqtt-t201] an eager connection opens at start; MQTT_EAGER wins over the connection either way', async () => {
    config.load({ sources: [testTool.source()] });
    const eager = MqttMemory.create('eager').configure({ eager: true }).attach();
    const lazy = MqttMemory.create('lazy').configure({ eager: false }).attach();
    const host = new MqttHost();
    await startHost(host);
    testMatch.same([eager.isConnected, lazy.isConnected], [true, false]);
    await host.close();
    await reset();
    config.load({ sources: [testTool.source({ MQTT_EAGER: 'false' })] });
    const forced = MqttMemory.create('eager').configure({ eager: true }).attach();
    const off = new MqttHost();
    await startHost(off);
    assert.equal(forced.isConnected, false);
    await off.close();
    await reset();
    config.load({ sources: [testTool.source({ MQTT_EAGER: 'on' })] });
    const every = MqttMemory.create('lazy').configure({ eager: false }).attach();
    const on = new MqttHost();
    await startHost(on);
    assert.equal(every.isConnected, true);
    await on.close();
  });

  test('[mqtt-t207] an optional connection whose first open fails is marked down, fails at once and is opened again in the background', async () => {
    config.load({ sources: [testTool.source()] });
    vi.useFakeTimers();
    const audit = FlakyMqtt.flaky('audit').configure({ eager: false }).optional().attach();
    const opens = vi.spyOn(audit, 'connect');
    const optionalHost = new MqttHost();
    await optionalHost.connect();
    await optionalHost.serve();
    try {
      assert.equal(audit.isConnected, false);
      assert.equal(connections.find('mqtt', 'audit')?.isIdle, true);
      audit.failOpen = new Error('connection refused');
      await assert.rejects(audit.publish('audits/written', { data: 1 }), MqttUnavailableError);
      const connection = connections.find('mqtt', 'audit');
      assert.equal(connection?.isUp, false);
      // Known to be down: the next use fails at once, without an open.
      await assert.rejects(audit.publish('audits/written', { data: 2 }), MqttUnavailableError);
      assert.equal(opens.mock.calls.length, 1);
      audit.failOpen = undefined;
      await vi.advanceTimersByTimeAsync(1000);
      assert.equal(connection.isUp, true);
      assert.equal(audit.isConnected, true);
      await audit.publish('audits/written', { data: 3 });
      assert.equal(audit.native.published.get('audits/written')?.length, 1);
    } finally {
      await optionalHost.close();
    }
  });

  test('[mqtt-t208] a memory connection opens at start, so its native reads at once; eager: false or MQTT_EAGER=false leave it for its first use', async () => {
    config.load({ sources: [testTool.source()] });
    const memory = MqttMemory.create('memory').configure({}).attach();
    const lazy = MqttMemory.create('lazy').configure({ eager: false }).attach();
    assert.equal(memory.$leyyo.isEager(), true);
    assert.equal(lazy.$leyyo.isEager(), false);
    const host = new MqttHost();
    await host.connect();
    await host.serve();
    try {
      assert.equal(memory.isConnected, true);
      assert.equal(connections.find('mqtt', 'memory')?.isIdle, false);
      assert.equal(memory.native.published.size, 0);
      assert.equal(lazy.isConnected, false);
    } finally {
      await host.close();
    }
    await reset();

    // The area's key still wins over the default of the memory driver.
    config.load({ sources: [testTool.source({ MQTT_EAGER: 'false' })] });
    const held = MqttMemory.create('held').configure({}).attach();
    assert.equal(held.$leyyo.isEager(), false);
  });

  test('[mqtt-t209] the native state of a memory connection opened on its first use is a developer error again after the close', async () => {
    config.load({ sources: [testTool.source()] });
    const lazy = MqttMemory.create('lazy').configure({ eager: false }).attach();
    const host = new MqttHost();
    await host.connect();
    await host.serve();
    try {
      await lazy.publish('orders/o-1/created', { data: 1 });
      assert.equal(lazy.native.published.size, 1);
    } finally {
      await host.close();
    }
    assert.equal(
      testTool.codeOf(() => lazy.native),
      'leyyo.mqtt.not-open',
    );
  });
});

describe('an aborted open', () => {
  test('[mqtt-t388] an open its caller aborts fails at once, so the next connect opens again; the late client is closed', async () => {
    const mqtt = FlakyMqtt.flaky('aborted').configure({}).attach();
    let release = (): void => undefined;
    mqtt.openGate = new Promise((resolve) => {
      release = resolve;
    });
    const controller = new AbortController();
    const connecting = mqtt.connect(controller.signal);
    await testTool.settle(1);
    controller.abort();
    await assert.rejects(connecting, MqttUnavailableError);
    // Aborted before it begins: nothing is opened.
    await assert.rejects(mqtt.connect(controller.signal), MqttUnavailableError);
    assert.equal(mqtt.isConnected, false);
    release();
    await testTool.settle(5);
    assert.equal(mqtt.isConnected, false);
    await mqtt.connect(new AbortController().signal);
    assert.equal(mqtt.isConnected, true);
    await mqtt.close();
  });

  test('[mqtt-t389] a first open past CONNECTIONS_OPEN_TIMEOUT_MS is given up; the next publish opens again', async () => {
    config.load({ sources: [testTool.source({ CONNECTIONS_OPEN_TIMEOUT_MS: '30' })] });
    const mqtt = FlakyMqtt.flaky('stuck').configure({ eager: false }).attach();
    const host = new MqttHost();
    await startHost(host);
    mqtt.openGate = new Promise(() => undefined);
    await assert.rejects(mqtt.publish('orders/created', { data: 1 }));
    await mqtt.publish('orders/created', { data: 2 });
    assert.equal(mqtt.native.published.get('orders/created')?.length, 1);
    await host.close();
  });
});
