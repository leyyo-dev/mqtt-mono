import { afterEach, describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
import { Config, config, connections, Field, testResets, type HookSet } from '@leyyo/core';
import { testMatch, testTool } from '@leyyo/core/testing';
import {
  MqttConnectionScopeItems,
  MqttHost,
  MqttSetup,
  MqttSubscriber,
  mqtts,
  mqttSubscribers,
  OnTopic,
  type MqttConnectionScope,
  type MqttHook,
  type MqttSettings,
} from '@leyyo/mqtt';
import { MqttMemory, type MqttMemoryOptions } from '@leyyo/mqtt/testing';
import en from '../src/assets/i18n/en.json' with { type: 'json' };

/** Runs both start hooks of the host, as the lifecycle does (`@OnBootstrap`, then `@OnServe`). */
async function startHost(host: MqttHost): Promise<void> {
  await host.connect();
  await host.serve();
}

afterEach(async () => {
  await reset();
});

/** Back to a process without mqtts, connections, mqttSubscribers or config. */
async function reset(): Promise<void> {
  await mqttSubscribers.stop();
  connections.$testReset();
  mqttSubscribers.$testReset();
  mqtts.$testReset();
  config.$testReset();
  await testResets.$testRun();
}

@Config('mqtt.test.ScopedMemoryConfig', { prefix: 'MQTT_SCOPED_MEMORY', onDemand: true })
class ScopedMemoryConfig implements MqttMemoryOptions {
  @Field('boolean')
  eager!: boolean;
}

/**
 * A memory MQTT broker with a config whose options ask for a client per request, as a driver that turns
 * its config's values (`toOptions`) might.
 */
class ScopedMemory extends MqttMemory {
  static scoped(name?: string): MqttSetup<ScopedMemory, MqttMemoryOptions, ScopedMemoryConfig> {
    return new MqttSetup<ScopedMemory, MqttMemoryOptions, ScopedMemoryConfig>(
      name,
      (settings, n, _library, hooks) => new ScopedMemory(n, settings, hooks),
      ScopedMemoryConfig,
    );
  }

  protected constructor(
    name: string,
    settings: MqttSettings<MqttMemoryOptions, ScopedMemoryConfig>,
    hooks: HookSet<MqttHook> | undefined,
  ) {
    super(name, settings, hooks);
  }

  protected override toOptions(values: ScopedMemoryConfig): MqttMemoryOptions {
    return { eager: values.eager, connectionScope: 'request' };
  }
}

/** A memory MQTT connection with a config whose driver runs per request, as an edge driver would. */
class ScopedEdgeMemory extends ScopedMemory {
  static scopedEdge(
    name?: string,
  ): MqttSetup<ScopedEdgeMemory, MqttMemoryOptions, ScopedMemoryConfig> {
    return new MqttSetup<ScopedEdgeMemory, MqttMemoryOptions, ScopedMemoryConfig>(
      name,
      (settings, n, _library, hooks) => new ScopedEdgeMemory(n, settings, hooks),
      ScopedMemoryConfig,
    );
  }

  protected override get connectionScopes(): readonly MqttConnectionScope[] {
    return ['process', 'request'];
  }
}

/** A memory MQTT broker that opens a client per request, as an edge driver would. */
class EdgeMemory extends MqttMemory {
  static edge(name?: string): MqttSetup<EdgeMemory, MqttMemoryOptions> {
    return new MqttSetup<EdgeMemory, MqttMemoryOptions>(
      name,
      (settings, n, _library, hooks) => new EdgeMemory(n, settings, hooks),
      undefined,
    );
  }

  protected override get connectionScopes(): readonly MqttConnectionScope[] {
    return ['process', 'request'];
  }
}

describe('connection scope', () => {
  test('[mqtt-t221] a connection runs for the process; a driver without request refuses it at attach, or at start from a config; the lazy open stays', async () => {
    config.load({ sources: [testTool.source()] });
    const main = MqttMemory.create('main').configure({}).attach();
    const given = MqttMemory.create('given')
      .configure({ connectionScope: 'process', eager: false })
      .attach();
    assert.equal(main.connectionScope, 'process');
    assert.equal(given.connectionScope, 'process');
    // The scope does not change when a connection opens (dsr.3.8): read at start, opened on use.
    const host = new MqttHost();
    await host.connect();
    await host.serve();
    assert.equal(main.isConnected, true);
    assert.equal(given.isConnected, false);
    await given.publish('devices/telemetry', { data: 1 });
    assert.equal(given.isConnected, true);
    await host.close();
    assert.equal(
      testTool.codeOf(() =>
        MqttMemory.create('edge').configure({ connectionScope: 'request' }).attach(),
      ),
      'leyyo.mqtt.unsupported-scope',
    );

    await reset();
    ScopedMemory.scoped().configure(ScopedMemoryConfig).attach();
    config.load({ sources: [testTool.source({ MQTT_SCOPED_MEMORY_EAGER: 'false' })] });
    assert.equal(
      await testTool.rejectionCodeOf(startHost(new MqttHost())),
      'leyyo.mqtt.unsupported-scope',
    );
  });

  test('[mqtt-t222] a driver that runs per request takes the request scope, never eager (not even by default) nor under a subscriber or subscribe; every scope has a text', async () => {
    config.load({ sources: [testTool.source()] });
    const edge = EdgeMemory.edge('edge')
      .configure({ connectionScope: 'request', eager: false })
      .attach();
    assert.equal(edge.connectionScope, 'request');
    const host = new MqttHost();
    await host.connect();
    await host.serve();
    assert.equal(edge.isConnected, false);
    await edge.publish('devices/telemetry', { data: 1 });
    assert.equal(edge.isConnected, true);
    await host.close();

    const texts = (en as Record<string, Record<string, string> | undefined>)[
      'leyyo.mqtt.MqttConnectionScope'
    ];
    testMatch.same(Object.keys(texts ?? {}).sort(), [...MqttConnectionScopeItems].sort());

    // Eager with request: refused at attach, and at start from the driver's key or MQTT_EAGER.
    await reset();
    assert.equal(
      testTool.codeOf(() =>
        EdgeMemory.edge('edge').configure({ connectionScope: 'request', eager: true }).attach(),
      ),
      'leyyo.mqtt.eager-request',
    );
    await reset();
    ScopedEdgeMemory.scopedEdge().configure(ScopedMemoryConfig).attach();
    config.load({ sources: [testTool.source({ MQTT_SCOPED_MEMORY_EAGER: 'true' })] });
    assert.equal(
      await testTool.rejectionCodeOf(startHost(new MqttHost())),
      'leyyo.mqtt.eager-request',
    );
    await reset();
    EdgeMemory.edge('edge').configure({ connectionScope: 'request' }).attach();
    config.load({ sources: [testTool.source({ MQTT_EAGER: 'true' })] });
    assert.equal(
      await testTool.rejectionCodeOf(startHost(new MqttHost())),
      'leyyo.mqtt.eager-request',
    );

    // The driver's default eagerness (on for the memory driver) is ignored under request: the
    // connection never opens at start. Subscribing on it directly is refused like the subscriber
    // pool.
    await reset();
    config.load({ sources: [testTool.source()] });
    const lazy = EdgeMemory.edge('edge').configure({ connectionScope: 'request' }).attach();
    const lazyHost = new MqttHost();
    await lazyHost.connect();
    await lazyHost.serve();
    assert.equal(lazy.isConnected, false);
    assert.equal(
      await testTool.rejectionCodeOf(
        lazy.subscribe({ filters: 'devices/telemetry', handler: () => Promise.resolve() }),
      ),
      'leyyo.mqtt.request-inbound',
    );
    await lazyHost.close();

    // A subscriber on a connection of the request scope: refused at start. Last: the class
    // stays registered.
    await reset();
    config.load({ sources: [testTool.source()] });
    EdgeMemory.edge('edge').configure({ connectionScope: 'request', eager: false }).attach();
    @MqttSubscriber({ mqtt: 'edge' })
    class EdgeSubscriber {
      @OnTopic('devices/telemetry')
      seen(): Promise<void> {
        return Promise.resolve();
      }
    }
    assert.equal(
      await testTool.rejectionCodeOf(startHost(new MqttHost())),
      'leyyo.mqtt.request-inbound',
    );
    assert.equal(EdgeSubscriber.name, 'EdgeSubscriber');
  });
});
