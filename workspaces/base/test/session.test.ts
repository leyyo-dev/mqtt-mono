import { afterEach, describe, test, vi } from 'vitest';
import { strict as assert } from 'node:assert';
import { testMatch } from '@leyyo/core/testing';
import { logger, messagingCommandTool, type HookSet } from '@leyyo/core';
import {
  MqttHost,
  mqtts,
  MqttSetup,
  MqttSubscriber,
  mqttSubscribers,
  OnTopic,
  type MqttHook,
  type MqttSettings,
  type MqttWireFilter,
} from '@leyyo/mqtt';
import { MqttMemory, type MqttMemoryOptions } from '@leyyo/mqtt/testing';

/** A memory connection that counts what it unsubscribes and lets a test hand it a message. */
class CountingMemory extends MqttMemory {
  static createCounting(name: string): MqttSetup<CountingMemory, MqttMemoryOptions> {
    return new MqttSetup<CountingMemory, MqttMemoryOptions>(
      name,
      (settings, n, _library, hooks) => new CountingMemory(n, settings, hooks),
      undefined,
    );
  }

  /** The filters unsubscribed on the server. */
  readonly unsubscribed: string[] = [];

  protected constructor(
    name: string,
    settings: MqttSettings<MqttMemoryOptions, MqttMemoryOptions>,
    hooks: HookSet<MqttHook> | undefined,
  ) {
    super(name, settings, hooks);
  }

  protected override unsubscribeWire(filters: readonly MqttWireFilter[]): Promise<void> {
    this.unsubscribed.push(...filters.map((f) => f.filter));
    return super.unsubscribeWire(filters);
  }

  /** A message the server sent, as the driver hands it on; resolves when it may be acknowledged. */
  deliver(topic: string, data: unknown): Promise<void> {
    return this.receive({
      topic,
      payload: Buffer.from(JSON.stringify(data)),
      qos: 1,
      isRetained: false,
      isDuplicate: false,
      headers: {},
    });
  }
}

/** A memory connection whose server refuses the next subscribes, as after a new session. */
class RefusingMemory extends MqttMemory {
  static createRefusing(name: string): MqttSetup<RefusingMemory, MqttMemoryOptions> {
    return new MqttSetup<RefusingMemory, MqttMemoryOptions>(
      name,
      (settings, n, _library, hooks) => new RefusingMemory(n, settings, hooks),
      undefined,
    );
  }

  /** How many of the next subscribes the server refuses. */
  refusals = 0;
  /** When set, a subscribe waits for it. */
  subscribeGate: Promise<void> | undefined;
  /** How many subscribes reached the server. */
  subscribes = 0;

  protected constructor(
    name: string,
    settings: MqttSettings<MqttMemoryOptions, MqttMemoryOptions>,
    hooks: HookSet<MqttHook> | undefined,
  ) {
    super(name, settings, hooks);
  }

  protected override async subscribeWire(
    filters: readonly MqttWireFilter[],
    id: number,
  ): Promise<void> {
    await this.subscribeGate;
    this.subscribes++;
    if (this.refusals > 0) {
      this.refusals--;
      throw new Error('not authorized');
    }
    await super.subscribeWire(filters, id);
  }

  /** What a driver does after a reconnect into a new session. */
  newSession(): Promise<void> {
    return this.resubscribe();
  }
}

/** Mounted by the host at its bootstrap. */
@MqttSubscriber({ mqtt: 'persistent' })
export class TelemetrySubscriber {
  @OnTopic('devices/+/telemetry')
  received(): Promise<void> {
    return Promise.resolve();
  }
}

afterEach(() => {
  mqttSubscribers.$testReset();
  mqtts.$testReset();
});

describe('sessions', () => {
  test('[mqtt-t137] a shutdown closes the connections without unsubscribing, so a persistent session keeps its subscriptions', async () => {
    const mqtt = CountingMemory.createCounting('persistent').configure({}).attach();
    const host = new MqttHost();
    await host.connect();
    await host.serve();
    testMatch.same(
      mqttSubscribers.list().map((s) => s.filters),
      [['devices/+/telemetry']],
    );
    await host.close();
    assert.equal(mqtt.isConnected, false);
    testMatch.same(mqtt.unsubscribed, []);
  });

  test('[mqtt-t138] a message that comes for a paused subscriber is kept and handled when it resumes', async () => {
    const mqtt = CountingMemory.createCounting('paused').configure({}).attach();
    await mqtt.connect();
    const got: unknown[] = [];
    const subscription = await mqtt.subscribe({
      filters: 'alerts/fire',
      handler: (message) => {
        got.push(message.data);
        return Promise.resolve();
      },
    });
    await mqtt.$leyyo.pauseReaders({ target: 'alerts/fire' });
    // Sent by the server before it took the unsubscribe of the pause.
    await mqtt.deliver('alerts/fire', { id: 1 });
    await mqtt.drain();
    testMatch.same(got, []);
    await mqtt.$leyyo.resumeReaders({ target: 'alerts/fire' });
    await mqtt.drain();
    testMatch.same(got, [{ id: 1 }]);
    await subscription.stop();
    await mqtt.close();
  });

  test('[mqtt-t139] a subscription refused after a new session is tried again until the server takes it', async () => {
    vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout'] });
    try {
      const mqtt = RefusingMemory.createRefusing('refused').configure({}).attach();
      await mqtt.connect();
      const subscription = await mqtt.subscribe({
        filters: 'alerts/fire',
        handler: () => Promise.resolve(),
      });
      const lines = logger.$testCapture();
      mqtt.subscribes = 0;
      mqtt.refusals = 2;
      await mqtt.newSession();
      assert.ok(mqtt.subscribes >= 1);
      await vi.advanceTimersByTimeAsync(10_000);
      assert.equal(mqtt.subscribes, 3);
      await vi.advanceTimersByTimeAsync(60_000);
      assert.equal(mqtt.subscribes, 3);
      testMatch.same(
        lines.map((l) => l.message),
        [
          'an MQTT subscriber could not be subscribed again',
          'an MQTT subscriber could not be subscribed again; it is tried again',
        ],
      );
      await subscription.stop();
      await mqtt.close();
    } finally {
      vi.useRealTimers();
    }
  });

  test('[mqtt-t140] a close stops the tries of a refused subscription', async () => {
    vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout'] });
    try {
      const mqtt = RefusingMemory.createRefusing('closed').configure({}).attach();
      await mqtt.connect();
      await mqtt.subscribe({ filters: 'alerts/fire', handler: () => Promise.resolve() });
      mqtt.subscribes = 0;
      mqtt.refusals = Number.MAX_SAFE_INTEGER;
      await mqtt.newSession();
      await vi.advanceTimersByTimeAsync(5_000);
      await mqtt.close();
      const after = mqtt.subscribes;
      assert.ok(after >= 2);
      await vi.advanceTimersByTimeAsync(120_000);
      assert.equal(mqtt.subscribes, after);
    } finally {
      vi.useRealTimers();
    }
  });

  test('[mqtt-t141] a resume the server refuses is tried again in the background until the subscriber runs', async () => {
    const mqtt = RefusingMemory.createRefusing('resume-retry').configure({}).attach();
    await mqtt.connect();
    const got: unknown[] = [];
    const subscription = await mqtt.subscribe({
      filters: 'alerts/fire',
      handler: (message) => {
        got.push(message.data);
        return Promise.resolve();
      },
    });
    await mqtt.$leyyo.pauseReaders({ target: 'alerts/fire' });
    // The resume and the first try in the background are refused.
    mqtt.subscribes = 0;
    mqtt.refusals = 2;
    const lines = logger.$testCapture();
    vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout'] });
    try {
      await mqtt.$leyyo.resumeReaders({ target: 'alerts/fire' });
      assert.equal(mqtt.subscribes, 1);
      // No other resume comes: the waits of the tries (about 1 s, then 2 s) subscribe it.
      await vi.advanceTimersByTimeAsync(5_000);
      assert.equal(mqtt.subscribes, 3);
      assert.equal(mqtt.refusals, 0);
      assert.equal(
        lines.filter(
          (l) =>
            l.message ===
            'an MQTT subscriber could not be subscribed again to resume it; trying later',
        ).length,
        1,
      );
    } finally {
      vi.useRealTimers();
      logger.$testReset();
    }
    await mqtt.publish('alerts/fire', { data: { id: 1 } });
    await mqtt.drain();
    testMatch.same(got, [{ id: 1 }]);
    await subscription.stop();
    await mqtt.close();
  });

  test('[mqtt-t286] a subscriber the server refused after a new session is down until a try in the background subscribes it', async () => {
    vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout'] });
    try {
      const mqtt = RefusingMemory.createRefusing('lost').configure({}).attach();
      await mqtt.connect();
      const subscription = await mqtt.subscribe({
        filters: 'alerts/fire',
        handler: () => Promise.resolve(),
      });
      const status = (): string[] => mqtt.subscribers().map((s) => s.status);
      testMatch.same(status(), ['running']);
      const lines = logger.$testCapture();
      mqtt.refusals = 2;
      await mqtt.newSession();
      testMatch.same(status(), ['down']);
      await vi.advanceTimersByTimeAsync(10_000);
      assert.equal(mqtt.refusals, 0);
      testMatch.same(status(), ['running']);
      assert.ok(lines.length > 0);
      logger.$testReset();
      await subscription.stop();
      testMatch.same(status(), []);
      await mqtt.close();
    } finally {
      vi.useRealTimers();
    }
  });

  test('[mqtt-t287] a subscriber is starting, then running; paused by the hub it is not down; a refused resume is down until it runs', async () => {
    const mqtt = RefusingMemory.createRefusing('states').configure({}).attach();
    await mqtt.connect();
    const status = (): string[] => mqtt.subscribers().map((s) => s.status);
    let open: () => void = () => undefined;
    mqtt.subscribeGate = new Promise((resolve) => {
      open = resolve;
    });
    const subscribing = mqtt.subscribe({
      filters: 'alerts/smoke',
      handler: () => Promise.resolve(),
    });
    await Promise.resolve();
    testMatch.same(mqtt.subscribers(), [
      { filters: ['alerts/smoke'], status: 'starting', handling: 0 },
    ]);
    open();
    const subscription = await subscribing;
    mqtt.subscribeGate = undefined;
    testMatch.same(status(), ['running']);
    // Through the hub's tool, which keeps the pause: a pause holds it.
    await messagingCommandTool.$leyyo.pause('mqtt', { target: 'alerts/smoke' });
    testMatch.same(status(), ['paused']);
    // The resume and the first try in the background are refused.
    mqtt.refusals = 2;
    logger.$testCapture();
    vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout'] });
    try {
      await messagingCommandTool.$leyyo.resume('mqtt', { target: 'alerts/smoke' });
      // Paused with no pause holding it: it should take messages and does not.
      testMatch.same(status(), ['down']);
      await vi.advanceTimersByTimeAsync(5_000);
      testMatch.same(status(), ['running']);
    } finally {
      vi.useRealTimers();
      logger.$testReset();
      messagingCommandTool.$testReset();
    }
    await subscription.stop();
    await mqtt.close();
  });
});
