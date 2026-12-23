import { afterEach, describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
import {
  type BaseError,
  Config,
  ConfigLoadError,
  config,
  connections,
  type DeveloperError,
  Field,
  type HookSet,
  Injectable,
  Input,
  logger,
  OnBootstrap,
  OnReady,
  Output,
  testResets,
} from '@leyyo/core';
import { testMatch, testTool } from '@leyyo/core/testing';
import {
  type MqttHook,
  MqttHost,
  type MqttOptions,
  MqttPublisher,
  type MqttSettings,
  MqttSetup,
  MqttSubscriber,
  mqttSubscribers,
  MqttUnavailableError,
  mqtts,
  OnTopic,
  PublishTopic,
  publishedTopic,
} from '@leyyo/mqtt';
import { MqttMemory, type MqttMemoryOptions } from '@leyyo/mqtt/testing';
import { FlakyMqtt, RefusingMqtt } from './fixtures/flaky.ts';

afterEach(async () => {
  await mqttSubscribers.stop();
  connections.$testReset();
  mqttSubscribers.$testReset();
  mqtts.$testReset();
  config.$testReset();
  await testResets.$testRun();
  heard.length = 0;
  steps.bootstrap = () => undefined;
  steps.ready = () => undefined;
});

/** A connection left for its first use, as a driver of a real server is by default. */
const COLD = { eager: false };

/** What the subscribers of this file got. */
const heard: string[] = [];

/** What the application's hooks of a test do; set by the test before the start. */
const steps: { bootstrap: () => Promise<void> | void; ready: () => Promise<void> | void } = {
  bootstrap: () => undefined,
  ready: () => undefined,
};

/** An application class whose bootstrap hook runs after `MqttHost` opened the connections. */
@Injectable()
class AppSetup {
  @OnBootstrap({ after: [MqttHost] })
  async attach(): Promise<void> {
    await steps.bootstrap();
  }

  @OnReady({ after: [MqttHost] })
  async use(): Promise<void> {
    await steps.ready();
  }
}

/** An application class whose bootstrap hook says it runs before `MqttHost`. */
@Injectable()
class EarlySetup {
  @OnBootstrap({ before: [MqttHost] })
  attach(): void {
    MqttMemory.create('early').configure(COLD).attach();
  }
}

/** A subscriber of the connection `late`, which no test attaches before the host's bootstrap hook. */
@MqttSubscriber({ mqtt: 'late' })
class LateSubscriber {
  @OnTopic('lates/entries')
  @Input('string')
  @Output('undefined')
  written(data: string): Promise<void> {
    heard.push(data);
    return Promise.resolve();
  }
}

/** A publisher of the connection `late`. */
@MqttPublisher({ mqtt: 'late' })
class LatePublisher {
  @PublishTopic('lates/entries')
  @Input('string')
  written(data: string): Promise<void> {
    return publishedTopic(data);
  }
}

@Config('mqtt.test.LateMemoryConfig', { prefix: 'MQTT_LATE_MEMORY', onDemand: true })
class LateMemoryConfig implements MqttOptions {
  @Field('leyyo.core.Integer')
  maxPending!: number;
}

/** A memory connection that reads `MQTT_LATE_MEMORY_*`, like a driver with a config class. */
class LateMemory extends MqttMemory {
  static createLate(name?: string): MqttSetup<LateMemory, MqttMemoryOptions> {
    return new MqttSetup<LateMemory, MqttMemoryOptions>(
      name,
      (settings, n, _library, hooks) => new LateMemory(n, settings, hooks),
      LateMemoryConfig,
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

/** A memory connection that keeps a persistent session, as MQTT.js with `clean: false`. */
class PersistentMemory extends RefusingMqtt {
  static persistent(name?: string): MqttSetup<PersistentMemory, MqttMemoryOptions> {
    return new MqttSetup<PersistentMemory, MqttMemoryOptions>(
      name,
      (settings, n, _library, hooks) => new PersistentMemory(n, settings, hooks),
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

  protected override hasPersistentSession(): boolean {
    return true;
  }
}

function load(env: Record<string, string> = {}): void {
  config.load({ sources: [testTool.source(env, 'env')] });
}

describe('connections attached inside a bootstrap hook (record-39)', () => {
  test('[mqtt-t336] a connection attached in a bootstrap hook after the host opens on its first publish, has its health check and closes at shutdown', async () => {
    const infra = testTool.infra();
    load();
    let late: MqttMemory | undefined;
    steps.bootstrap = () => {
      late = MqttMemory.create('late').configure(COLD).attach();
    };
    const lifecycle = testTool.lifecycle([MqttHost, AppSetup]);
    await lifecycle.start();
    try {
      assert.ok(late !== undefined);
      assert.equal(late.isConnected, false);
      assert.equal(connections.find('mqtt', 'late')?.isIdle, true);
      assert.ok(infra.checks.has('mqtt-late'));
      await late.publish('lates/entries', { data: 'a' });
      assert.equal(late.isConnected, true);
    } finally {
      await lifecycle.stop();
    }
    assert.equal(late.isConnected, false);
  });

  test('[mqtt-t337] an eager connection attached in a bootstrap hook is open before the ready hooks use it, opened once', async () => {
    load();
    let late: RefusingMqtt | undefined;
    let wasOpenAtReady: boolean | undefined;
    steps.bootstrap = () => {
      late = RefusingMqtt.refusing('late').configure({ eager: true }).attach();
    };
    steps.ready = async () => {
      wasOpenAtReady = late?.isConnected;
      await late?.publish('lates/entries', { data: 'a' });
    };
    const lifecycle = testTool.lifecycle([MqttHost, AppSetup]);
    await lifecycle.start();
    try {
      assert.equal(wasOpenAtReady, true);
      assert.equal(late?.opensBegun, 1);
    } finally {
      await lifecycle.stop();
    }
    assert.equal(late.isConnected, false);
  });

  test('[mqtt-t338] an eager connection attached in a bootstrap hook that cannot open fails the start with MqttUnavailableError', async () => {
    load({ CONNECTIONS_START_TRIES: '1' });
    steps.bootstrap = () => {
      const late = FlakyMqtt.flaky('late').configure({ eager: true }).attach();
      late.failOpen = new MqttUnavailableError({ connection: 'late', op: 'connect' });
    };
    const lifecycle = testTool.lifecycle([MqttHost, AppSetup]);
    const error = (await testTool.rejectionOf(lifecycle.start())) as BaseError;
    testMatch.like(error.params, { target: 'MqttHost', member: 'connectLate' });
    assert.ok(error.$causes[0] instanceof MqttUnavailableError, String(error.$causes[0]));
    assert.equal(lifecycle.state, 'failed');
  });

  test('[mqtt-t339] a wrong config of a connection attached in a bootstrap hook fails the start', async () => {
    load({ MQTT_LATE_MEMORY_MAX_PENDING: 'many' });
    steps.bootstrap = () => {
      LateMemory.createLate('late').configure(LateMemoryConfig).attach();
    };
    const lifecycle = testTool.lifecycle([MqttHost, AppSetup]);
    const error = (await testTool.rejectionOf(lifecycle.start())) as BaseError;
    assert.ok(error.$causes[0] instanceof ConfigLoadError, String(error.$causes[0]));
  });

  test('[mqtt-t340] the subscribers and publishers of a connection attached in a bootstrap hook are prepared, declared and take messages like those of one attached in time', async () => {
    const infra = testTool.infra();
    load();
    let late: RefusingMqtt | undefined;
    steps.bootstrap = () => {
      // Left for its first use: its subscriber opens it at start.
      late = RefusingMqtt.refusing('late').configure(COLD).attach();
    };
    let wasOpenAtReady: boolean | undefined;
    steps.ready = () => {
      wasOpenAtReady = late?.isConnected;
    };
    const lifecycle = testTool.lifecycle([MqttHost, AppSetup, LateSubscriber, LatePublisher]);
    await lifecycle.start();
    try {
      assert.ok(late !== undefined);
      assert.equal(wasOpenAtReady, true);
      assert.equal(late.opensBegun, 1);
      const connection = infra.checks.get('mqtt-late')?.connection;
      // The subscribers first, then the publishers, as at bootstrap.
      testMatch.same(connection?.users, [LateSubscriber.name, LatePublisher.name]);
      assert.equal(connection?.hasInbound, true);
      assert.equal(mqttSubscribers.list().length, 1);
      assert.equal(late.subscribers().length, 1);
      await new LatePublisher().written('a');
      await late.drain();
      testMatch.same(heard, ['a']);
    } finally {
      await lifecycle.stop();
    }
    assert.equal(mqttSubscribers.list().length, 0);
    assert.equal(late.isConnected, false);
  });

  test('[mqtt-t341] a subscriber or a publisher whose connection is never attached still fails the start with leyyo.mqtt.not-found', async () => {
    load();
    MqttMemory.create().configure({}).attach();
    for (const cls of [LateSubscriber, LatePublisher]) {
      const lifecycle = testTool.lifecycle([MqttHost, AppSetup, cls]);
      const error = (await testTool.rejectionOf(lifecycle.start())) as BaseError;
      assert.equal((error as DeveloperError).code, 'leyyo.mqtt.not-found');
      testMatch.like(error.params, { name: 'late' });
      assert.equal(lifecycle.state, 'failed');
      assert.equal(mqttSubscribers.list().length, 0);
    }
  });

  test('[mqtt-t353] a setup left without attach() in a bootstrap hook, attached by the check of the named connections at verify, fails the start with its wrong config', async () => {
    load({ MQTT_LATE_MEMORY_MAX_PENDING: 'many' });
    steps.bootstrap = () => {
      // No `.attach()`: the host's own check at `verify` attaches it, after it waited for the others.
      LateMemory.createLate('late').configure(LateMemoryConfig);
    };
    const lifecycle = testTool.lifecycle([MqttHost, AppSetup, LatePublisher]);
    const error = (await testTool.rejectionOf(lifecycle.start())) as BaseError;
    testMatch.like(error.params, { target: 'MqttHost', member: 'connectLate' });
    assert.ok(error.$causes[0] instanceof ConfigLoadError, String(error.$causes[0]));
    assert.equal(lifecycle.state, 'failed');
  });

  test('[mqtt-t342] a connection attached while the application runs opens on its first publish and closes at shutdown; an eager one that cannot open is logged as an error', async () => {
    const infra = testTool.infra();
    load({ CONNECTIONS_START_TRIES: '1' });
    const lifecycle = testTool.lifecycle([MqttHost, AppSetup]);
    await lifecycle.start();
    const lines = logger.$testCapture();
    const late = MqttMemory.create('runtime').configure(COLD).attach();
    try {
      assert.equal(connections.find('mqtt', 'runtime')?.isIdle, true);
      assert.ok(infra.checks.has('mqtt-runtime'));
      await late.publish('lates/entries', { data: 'a' });
      assert.equal(late.isConnected, true);
      const failing = FlakyMqtt.flaky('failing').configure({ eager: true }).attach();
      failing.failOpen = new MqttUnavailableError({ connection: 'failing', op: 'connect' });
      await testTool.until(() =>
        lines.some((line) => line.message === 'An MQTT connection attached after the start failed'),
      );
      assert.ok(
        (await testTool.rejectionOf(failing.publish('lates/entries', { data: 'a' }))) instanceof
          MqttUnavailableError,
      );
    } finally {
      await lifecycle.stop();
    }
    assert.equal(late.isConnected, false);
  });

  test('[mqtt-t343] a connection with a persistent session attached in a bootstrap hook, with a subscriber, opens at serve as one attached in time, opened once', async () => {
    load();
    let late: PersistentMemory | undefined;
    steps.bootstrap = () => {
      late = PersistentMemory.persistent('late').configure(COLD).attach();
    };
    let wasOpenAtReady: boolean | undefined;
    steps.ready = () => {
      wasOpenAtReady = late?.isConnected;
    };
    const lifecycle = testTool.lifecycle([MqttHost, AppSetup, LateSubscriber]);
    await lifecycle.start();
    try {
      assert.ok(late !== undefined);
      // Its server sends the session's queue as it opens: left for serve, after the checks.
      assert.equal(wasOpenAtReady, false);
      assert.equal(late.isConnected, true);
      assert.equal(late.opensBegun, 1);
      assert.equal(mqttSubscribers.list().length, 1);
      await late.publish('lates/entries', { data: 'c' });
      await late.drain();
      testMatch.same(heard, ['c']);
    } finally {
      await lifecycle.stop();
    }
    assert.equal(late.isConnected, false);
  });

  test('[mqtt-t344] a bootstrap hook that says before: [MqttHost] attaches in time; a connection attached after the shutdown is not opened', async () => {
    load();
    const lifecycle = testTool.lifecycle([MqttHost, EarlySetup]);
    await lifecycle.start();
    try {
      assert.equal(connections.find('mqtt', 'early')?.isIdle, true);
      await mqtts.get('early').publish('lates/entries', { data: 'a' });
    } finally {
      await lifecycle.stop();
    }
    const after = RefusingMqtt.refusing('after').configure({ eager: true }).attach();
    await testTool.flush();
    assert.equal(after.isConnected, false);
    assert.equal(after.opensBegun, 0);
  });

  test('[mqtt-t345] the subscribers of a connection attached in a bootstrap hook with its listeners off are held back, and mqttSubscribers.start subscribes them', async () => {
    const infra = testTool.infra();
    load();
    let late: MqttMemory | undefined;
    steps.bootstrap = () => {
      late = MqttMemory.create('late')
        .configure({ ...COLD, listeners: false })
        .attach();
    };
    const lifecycle = testTool.lifecycle([MqttHost, AppSetup, LateSubscriber]);
    await lifecycle.start();
    try {
      assert.ok(late !== undefined);
      assert.equal(late.isConnected, false);
      testMatch.same(mqttSubscribers.held('late'), [LateSubscriber.name]);
      testMatch.same(infra.checks.get('mqtt-late')?.connection?.users, [LateSubscriber.name]);
      assert.equal(mqttSubscribers.list().length, 0);
      await mqttSubscribers.start('late');
      assert.equal(mqttSubscribers.list().length, 1);
      await late.publish('lates/entries', { data: 'b' });
      await late.drain();
      testMatch.same(heard, ['b']);
    } finally {
      await lifecycle.stop();
    }
    assert.equal(late.isConnected, false);
  });
});
