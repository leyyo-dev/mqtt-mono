import { afterEach, describe, test, vi } from 'vitest';
import { strict as assert } from 'node:assert';
import {
  type BaseError,
  config,
  connections,
  type HookSet,
  Injectable,
  isolated,
  logger,
  OnBootstrap,
  OnReady,
  provider,
  type ProviderFactory,
  testResets,
} from '@leyyo/core';
import { testMatch, testTool } from '@leyyo/core/testing';
import {
  type MqttBrokerAddress,
  MqttBrokerHost,
  MqttBrokerProvider,
  MqttBrokerSetup,
  type MqttBrokerSetupOptions,
  type MqttHook,
  MqttHost,
  type MqttSettings,
  MqttSetup,
  mqttSubscribers,
  MqttUnavailableError,
  mqtts,
} from '@leyyo/mqtt';
import { MqttMemory, type MqttMemoryOptions } from '@leyyo/mqtt/testing';

/** What the broker and the connections of this file did, in order. */
const calls: string[] = [];

/** How the next broker of a test listens; set by the test before the attach. */
const listening: { waitMs: number; fail: Error | undefined } = { waitMs: 0, fail: undefined };

/** A broker that notes when it starts and stops; its listen takes `waitMs` and may fail. */
class LateBrokerProvider extends MqttBrokerProvider<undefined> {
  readonly native = undefined;
  private _address: MqttBrokerAddress | undefined;

  static create(): MqttBrokerSetup<LateBrokerProvider> {
    const factory: ProviderFactory<LateBrokerProvider, MqttBrokerSetupOptions> = (o, n) =>
      new LateBrokerProvider(n, o);
    return new MqttBrokerSetup(undefined, factory);
  }

  protected constructor(name: string | undefined, options: Readonly<MqttBrokerSetupOptions>) {
    super('late', name, options.broker);
  }

  get address(): MqttBrokerAddress | undefined {
    return this._address;
  }

  async listen(): Promise<MqttBrokerAddress> {
    calls.push('broker:listen');
    await new Promise((resolve) => setTimeout(resolve, listening.waitMs));
    if (listening.fail !== undefined) {
      calls.push('broker:failed');
      throw listening.fail;
    }
    this._address = { host: this.host, port: this.port };
    calls.push('broker:listening');
    return this._address;
  }

  close(): Promise<void> {
    calls.push('broker:close');
    this._address = undefined;
    return Promise.resolve();
  }
}

/** A memory connection that notes its open, and whether the broker of the process listened then. */
class ClientMqtt extends MqttMemory {
  static client(name?: string): MqttSetup<ClientMqtt, MqttMemoryOptions> {
    return new MqttSetup<ClientMqtt, MqttMemoryOptions>(
      name,
      (settings, n, _library, hooks) => new ClientMqtt(n, settings, hooks),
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

  protected override open(): Promise<void> {
    const isListening = provider.find(MqttBrokerProvider)?.address !== undefined;
    calls.push(`${this.name}:open:${isListening ? 'listening' : 'no-broker'}`);
    return super.open();
  }
}

/** What the application's hooks of a test do; set by the test before the start. */
const steps: { bootstrap: () => Promise<void> | void; ready: () => Promise<void> | void } = {
  bootstrap: () => undefined,
  ready: () => undefined,
};

/** An application class whose hooks run after the hosts'. */
@Injectable()
class AppSetup {
  @OnBootstrap({ after: [MqttBrokerHost, MqttHost] })
  async attach(): Promise<void> {
    await steps.bootstrap();
  }

  @OnReady({ after: [MqttBrokerHost, MqttHost] })
  async use(): Promise<void> {
    await steps.ready();
  }
}

/** An application class whose bootstrap hook says it runs before `MqttBrokerHost`. */
@Injectable()
class EarlySetup {
  @OnBootstrap({ before: [MqttBrokerHost] })
  attach(): void {
    LateBrokerProvider.create().broker({ port: 0 }).attach();
  }
}

const HOSTS = [MqttBrokerHost, MqttHost, AppSetup];

afterEach(async () => {
  await mqttSubscribers.stop();
  connections.$testReset();
  mqttSubscribers.$testReset();
  mqtts.$testReset();
  config.$testReset();
  await testResets.$testRun();
  calls.length = 0;
  listening.waitMs = 0;
  listening.fail = undefined;
  steps.bootstrap = () => undefined;
  steps.ready = () => undefined;
});

function load(): void {
  config.load({ sources: [testTool.source({}, 'env')] });
}

describe('a broker attached after the broker host started (record-39)', () => {
  test('[mqtt-t346] a broker attached in a bootstrap hook after the host listens before the ready hooks, once, has its health check and closes at shutdown', async () => {
    const infra = testTool.infra();
    load();
    listening.waitMs = 10;
    let wasListeningAtReady: boolean | undefined;
    steps.bootstrap = () => {
      LateBrokerProvider.create().broker({ port: 0 }).attach();
      // Registered in the attach itself, before the listen ended.
      calls.push(`check:${String(infra.checks.has('mqtt-broker-late'))}`);
    };
    steps.ready = () => {
      wasListeningAtReady = provider.get(MqttBrokerProvider).address !== undefined;
    };
    const lifecycle = testTool.lifecycle(HOSTS);
    await lifecycle.start();
    try {
      assert.equal(wasListeningAtReady, true);
      const check = infra.checks.get('mqtt-broker-late');
      assert.equal(check?.critical, false);
      assert.equal(await check.check(new AbortController().signal), undefined);
    } finally {
      await lifecycle.stop();
    }
    testMatch.same(calls, ['broker:listen', 'check:true', 'broker:listening', 'broker:close']);
  });

  test('[mqtt-t347] a broker attached in a bootstrap hook that cannot listen fails the start with its own error, at connectLate of the broker host', async () => {
    load();
    const refused = new MqttUnavailableError({ connection: 'late', driver: 'late', op: 'listen' });
    listening.fail = refused;
    steps.bootstrap = () => {
      LateBrokerProvider.create().broker({ port: 0 }).attach();
      // A connection to it fails too; the broker's error is the one the start reports.
      ClientMqtt.client('main').configure({ eager: true }).attach();
    };
    const lifecycle = testTool.lifecycle(HOSTS);
    const error = (await testTool.rejectionOf(lifecycle.start())) as BaseError;
    testMatch.like(error.params, { target: 'MqttBrokerHost', member: 'connectLate' });
    assert.equal(error.$causes[0], refused);
    assert.equal(lifecycle.state, 'failed');
    testMatch.same(calls.slice(0, 2), ['broker:listen', 'broker:failed']);
  });

  test('[mqtt-t348] a late broker listens before a connection attached with it opens, whichever is attached first in the turn', async () => {
    for (const order of ['broker-first', 'connection-first']) {
      load();
      listening.waitMs = 10;
      steps.bootstrap = () => {
        if (order === 'broker-first') {
          LateBrokerProvider.create().broker({ port: 0 }).attach();
        }
        ClientMqtt.client('main').configure({ eager: true }).attach();
        if (order === 'connection-first') {
          LateBrokerProvider.create().broker({ port: 0 }).attach();
        }
      };
      const lifecycle = testTool.lifecycle(HOSTS);
      await lifecycle.start();
      try {
        assert.equal(mqtts.get('main').isConnected, true, order);
      } finally {
        await lifecycle.stop();
      }
      testMatch.same(
        calls,
        ['broker:listen', 'broker:listening', 'main:open:listening', 'broker:close'],
        order,
      );
      calls.length = 0;
      connections.$testReset();
      mqtts.$testReset();
      config.$testReset();
      await testResets.$testRun();
    }
  });

  test('[mqtt-t349] a broker attached while the application runs listens and is checked; the first publish of a cold connection waits for its listen; one that cannot listen is logged as an error', async () => {
    const infra = testTool.infra();
    load();
    const cold = ClientMqtt.client('main').configure({ eager: false }).attach();
    const lifecycle = testTool.lifecycle(HOSTS);
    await lifecycle.start();
    try {
      assert.equal(cold.isConnected, false);
      listening.waitMs = 10;
      LateBrokerProvider.create().broker({ port: 0 }).attach();
      assert.ok(infra.checks.has('mqtt-broker-late'));
      await cold.publish('lates/entries', { data: 'a' });
      testMatch.same(calls, ['broker:listen', 'broker:listening', 'main:open:listening']);
    } finally {
      await lifecycle.stop();
    }
    testMatch.same(calls.at(-1), 'broker:close');
    calls.length = 0;
    connections.$testReset();
    mqtts.$testReset();
    await testResets.$testRun();

    const again = testTool.lifecycle(HOSTS);
    await again.start();
    const lines = logger.$testCapture();
    try {
      listening.fail = new MqttUnavailableError({ connection: 'late', op: 'listen' });
      LateBrokerProvider.create().broker({ port: 0 }).attach();
      await testTool.until(() =>
        lines.some(
          (line) => line.message === 'An MQTT broker attached after the start failed to listen',
        ),
      );
      await assert.rejects(
        provider.get(MqttBrokerProvider).checkHealth(),
        (e: unknown) => e instanceof MqttUnavailableError,
      );
    } finally {
      await again.stop();
    }
  });

  test('[mqtt-t350] a broker attached in time, or in a hook that says before: [MqttBrokerHost], listens once; one attached after the shutdown is not started', async () => {
    load();
    const lifecycle = testTool.lifecycle([MqttBrokerHost, MqttHost, EarlySetup]);
    await lifecycle.start();
    await lifecycle.stop();
    testMatch.same(calls, ['broker:listen', 'broker:listening', 'broker:close']);
    calls.length = 0;
    await testResets.$testRun();

    LateBrokerProvider.create().broker({ port: 0 }).attach();
    const host = new MqttBrokerHost();
    await host.start();
    await host.connectLate();
    await host.stop();
    testMatch.same(calls, ['broker:listen', 'broker:listening', 'broker:close']);
    calls.length = 0;
    await testResets.$testRun();

    // The watch ended with the shutdown.
    const after = LateBrokerProvider.create().broker({ port: 0 }).attach();
    await testTool.flush();
    assert.equal(after.address, undefined);
    testMatch.same(calls, []);
  });

  test('[mqtt-t351] a host by hand: connectLate rejects with the error of a late listen; a test reset ends the watch; an isolated worker starts no late broker', async () => {
    const host = new MqttBrokerHost();
    await host.start();
    const refused = new MqttUnavailableError({ connection: 'late', op: 'listen' });
    listening.fail = refused;
    LateBrokerProvider.create().broker({ port: 0 }).attach();
    assert.equal(await testTool.rejectionOf(host.connectLate()), refused);
    await host.stop();
    calls.length = 0;
    listening.fail = undefined;
    await testResets.$testRun();

    await new MqttBrokerHost().start();
    await testResets.$testRun();
    LateBrokerProvider.create().broker({ port: 0 }).attach();
    await testTool.flush();
    testMatch.same(calls, []);
    await testResets.$testRun();

    const isWorker = vi.spyOn(isolated, 'isWorker', 'get').mockReturnValue(true);
    try {
      const inWorker = new MqttBrokerHost();
      await inWorker.start();
      LateBrokerProvider.create().broker({ port: 0 }).attach();
      await inWorker.connectLate();
      testMatch.same(calls, []);
    } finally {
      isWorker.mockRestore();
    }
  });
});
