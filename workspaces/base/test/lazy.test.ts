import { afterEach, describe, test, vi } from 'vitest';
import { strict as assert } from 'node:assert';
import {
  Config,
  ConfigLoadError,
  config,
  connections,
  type ConnectionDirection,
  Field,
  type HookSet,
  Input,
  logger,
  Output,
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
  MqttSubscriber,
  mqttSubscribers,
  MqttUnavailableError,
  OnTopic,
} from '@leyyo/mqtt';
import { MqttMemory, type MqttMemoryOptions } from '@leyyo/mqtt/testing';
import { FlakyMqtt, RefusingMqtt } from './fixtures/flaky.ts';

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

/** What the subscribers of this file got. */
const got: string[] = [];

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

describe('connections opened on their first use', () => {
  test('[mqtt-t199] a connection without subscribers stays closed at start, healthy while optional, and opens on its first publish, once for concurrent ones; a required one is opened by its check', async () => {
    config.load({ sources: [testTool.source()] });
    const infra = testTool.infra();
    const main = RefusingMqtt.refusing().configure({ eager: false }).optional().attach();
    const needed = MqttMemory.create('needed').configure({ eager: false }).attach();
    const host = new MqttHost();
    await host.connect();
    await host.serve();
    try {
      assert.equal(main.isConnected, false);
      assert.equal(connections.find('mqtt', 'main')?.isIdle, true);
      const check = infra.checks.get('mqtt-main');
      assert.ok(check !== undefined);
      testMatch.same(await check.check(new AbortController().signal), {
        status: 'UP',
        details: { connection: 'idle' },
      });
      let release = (): void => undefined;
      main.openGate = new Promise<void>((resolve) => {
        release = resolve;
      });
      const open = vi.spyOn(main, 'connect');
      const sends = [1, 2, 3].map((i) => main.publish('orders/o-1/created', { data: i }));
      release();
      await Promise.all(sends);
      assert.equal(main.isConnected, true);
      // One open of the connection: `connect` is called by its first use only.
      assert.equal(open.mock.calls.length, 1);
      assert.equal(main.native.published.get('orders/o-1/created')?.length, 3);
      assert.equal(connections.find('mqtt', 'main')?.isIdle, false);
      await check.check(new AbortController().signal);
      // A required connection left idle is opened by its check, so a broker that is down reads
      // DOWN before the first call.
      assert.equal(needed.isConnected, false);
      // A ping resolves with nothing: the check holds.
      assert.equal(
        await infra.checks.get('mqtt-needed')?.check(new AbortController().signal),
        undefined,
      );
      assert.equal(needed.isConnected, true);
    } finally {
      await host.close();
    }
  });

  test('[mqtt-t200] a wrong config still stops the start of a connection that would open later; a subscriber on a driver that only publishes is a developer error; the embedded broker is inbound', async () => {
    config.load({ sources: [testTool.source({ MQTT_LAZY_MEMORY_MAX_PENDING: 'many' })] });
    const lazy = LazyMemory.createLazy().configure(LazyMemoryConfig).attach();
    await assert.rejects(startHost(new MqttHost()), ConfigLoadError);
    assert.equal(lazy.isConnected, false);
    await reset();
    config.load({ sources: [testTool.source()] });
    @MqttSubscriber({ mqtt: 'events' })
    class AuditSubscriber {
      @OnTopic('audits/+/written')
      @Input('string')
      @Output('undefined')
      written(data: string): Promise<void> {
        got.push(data);
        return Promise.resolve();
      }
    }
    assert.equal(AuditSubscriber.name, 'AuditSubscriber');
    const events = SendOnlyMemory.createSendOnly('events').configure({}).attach();
    assert.equal(events.direction, 'outbound');
    assert.equal(MqttMemory.create('other').configure({}).attach().direction, 'mixed');
    assert.equal(
      await testTool.rejectionCodeOf(startHost(new MqttHost())),
      'leyyo.core.connections.inbound-on-outbound',
    );
    assert.equal(events.isConnected, false);
    // An MQTT broker in the process (Aedes) takes clients: it always listens at start.
    assert.equal(MqttBrokerProvider.direction, 'inbound');
  });

  // After mqtt-t200: its subscriber stays in the registry, bound to the connection `events`.
  test('[mqtt-t201] a subscriber or eager opens a connection at start (MQTT_EAGER wins); held-back subscribers wait, logged once and shown in the health check, until mqttSubscribers.start (MQTT_LISTENERS=off wins)', async () => {
    config.load({ sources: [testTool.source()] });
    const events = MqttMemory.create('events').configure({}).attach();
    const eager = MqttMemory.create('eager').configure({ eager: true }).attach();
    const lazy = MqttMemory.create('lazy').configure({ eager: false }).attach();
    const host = new MqttHost();
    await host.connect();
    await host.serve();
    testMatch.same([events.isConnected, eager.isConnected, lazy.isConnected], [true, true, false]);
    assert.equal(mqttSubscribers.list().length, 1);
    assert.equal(connections.find('mqtt', 'events')?.hasInbound, true);
    await events.publish('audits/a-1/written', { data: 'first' });
    await events.drain();
    testMatch.same(got, ['first']);
    await host.close();
    await reset();
    config.load({ sources: [testTool.source({ MQTT_EAGER: 'false' })] });
    const forced = MqttMemory.create('eager').configure({ eager: true }).attach();
    const area = MqttMemory.create('events').configure({}).attach();
    const off = new MqttHost();
    await off.connect();
    // `events` has a subscriber, so it opens; `eager` gave way to MQTT_EAGER=false.
    testMatch.same([area.isConnected, forced.isConnected], [true, false]);
    await off.close();
    await reset();
    config.load({ sources: [testTool.source({ MQTT_EAGER: 'on' })] });
    MqttMemory.create('events').configure({}).attach();
    const every = MqttMemory.create('lazy').configure({ eager: false }).attach();
    const on = new MqttHost();
    await on.connect();
    assert.equal(every.isConnected, true);
    await on.close();
    await reset();
    config.load({ sources: [testTool.source()] });
    const infra = testTool.infra();
    const lines = logger.$testCapture();
    const held = MqttMemory.create('events')
      .configure({ listeners: false, eager: false })
      .optional()
      .attach();
    const heldHost = new MqttHost();
    await heldHost.connect();
    await heldHost.serve();
    try {
      assert.equal(held.isConnected, false);
      assert.equal(mqttSubscribers.list().length, 0);
      testMatch.same(mqttSubscribers.held(), ['AuditSubscriber']);
      testMatch.same(mqttSubscribers.held('other'), []);
      const heldLines = lines.filter((l) => l.message.startsWith('subscribers held back'));
      assert.equal(heldLines.length, 1);
      const [line] = heldLines;
      assert.ok(line !== undefined);
      assert.equal(line.level, 'info');
      testMatch.like(line.fields, { mqtt: 'events', subscribers: ['AuditSubscriber'] });
      const check = infra.checks.get('mqtt-events');
      assert.ok(check !== undefined);
      testMatch.same(await check.check(new AbortController().signal), {
        status: 'UP',
        details: { connection: 'idle', held: ['AuditSubscriber'] },
      });
      await mqttSubscribers.start('events');
      assert.equal(held.isConnected, true);
      assert.equal(mqttSubscribers.list().length, 1);
      testMatch.same(mqttSubscribers.held(), []);
      assert.equal(connections.find('mqtt', 'events')?.hasInbound, true);
      await held.publish('audits/a-1/written', { data: 'held' });
      await held.drain();
      testMatch.same(got.at(-1), 'held');
    } finally {
      await heldHost.close();
    }
    await reset();
    // MQTT_LISTENERS=off holds the subscribers of every connection back, over its own setting.
    config.load({ sources: [testTool.source({ MQTT_LISTENERS: 'off' })] });
    const areaInfra = testTool.infra();
    const listening = MqttMemory.create('events')
      .configure({ listeners: true, eager: false })
      .attach();
    const offHost = new MqttHost();
    await offHost.connect();
    await offHost.serve();
    try {
      assert.equal(listening.isConnected, false);
      testMatch.same(mqttSubscribers.held('events'), ['AuditSubscriber']);
      // Opened by a publish, the connection is checked as usual; the held one is in the details.
      await listening.publish('audits/a-1/written', { data: 'sent' });
      const check = areaInfra.checks.get('mqtt-events');
      assert.ok(check !== undefined);
      testMatch.same(await check.check(new AbortController().signal), {
        status: 'UP',
        details: { held: ['AuditSubscriber'] },
      });
      await mqttSubscribers.start();
      assert.equal(mqttSubscribers.list().length, 1);
    } finally {
      await offHost.close();
    }
  });

  // After mqtt-t201: the subscriber of mqtt-t200 is still bound to the connection `events`.
  test('[mqtt-t207] a first open that fails: a required connection fails the call as unavailable and opens again on its next use; an optional one is marked down, fails at once and is opened again in the background', async () => {
    config.load({ sources: [testTool.source()] });
    const main = FlakyMqtt.flaky().configure({ eager: false }).attach();
    MqttMemory.create('events').configure({}).attach();
    const open = vi.spyOn(main, 'connect');
    const host = new MqttHost();
    await host.connect();
    await host.serve();
    try {
      assert.equal(main.isConnected, false);
      main.failOpen = new Error('connection refused');
      await assert.rejects(main.publish('orders/o-1/created', { data: 1 }), MqttUnavailableError);
      assert.equal(main.isConnected, false);
      // A required connection is not failed at once: its next use reaches the broker again.
      await assert.rejects(main.publish('orders/o-1/created', { data: 2 }), MqttUnavailableError);
      assert.equal(open.mock.calls.length, 2);
      main.failOpen = undefined;
      await main.publish('orders/o-1/created', { data: 3 });
      assert.equal(main.isConnected, true);
      assert.equal(open.mock.calls.length, 3);
      assert.equal(connections.find('mqtt', 'main')?.isUp, true);
      // Only the last publish reached the broker.
      assert.equal(main.native.published.get('orders/o-1/created')?.length, 1);
    } finally {
      await host.close();
    }
    await reset();
    config.load({ sources: [testTool.source()] });
    vi.useFakeTimers();
    const audit = FlakyMqtt.flaky('audit').configure({ eager: false }).optional().attach();
    MqttMemory.create('events').configure({}).attach();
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
    // The subscriber of mqtt-t200 is still bound to the connection `events`.
    MqttMemory.create('events').configure({}).attach();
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

  test('[mqtt-t209] the native state of a memory connection is a developer error while it is not open, before the first open and after the close', async () => {
    config.load({ sources: [testTool.source()] });
    const lazy = MqttMemory.create('lazy').configure({ eager: false }).attach();
    MqttMemory.create('events').configure({}).attach();
    const host = new MqttHost();
    await host.connect();
    await host.serve();
    try {
      assert.equal(lazy.isConnected, false);
      assert.equal(
        testTool.codeOf(() => lazy.native),
        'leyyo.mqtt.not-open',
      );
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
