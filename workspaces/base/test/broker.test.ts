import { afterEach, describe, test, vi } from 'vitest';
import { strict as assert } from 'node:assert';
import { testMatch, testTool } from '@leyyo/core/testing';
import { isolated, provider, stereotypes, testResets, type ProviderFactory } from '@leyyo/core';
import {
  MqttBrokerHost,
  MqttBrokerProvider,
  MqttBrokerSetup,
  MqttHost,
  mqtts,
  MqttUnavailableError,
  type MqttBrokerAddress,
  type MqttBrokerSetupOptions,
} from '@leyyo/mqtt';
import { MqttMemory } from '@leyyo/mqtt/testing';

const calls: string[] = [];

/** A broker that only notes when it starts and stops. */
class FakeBrokerProvider extends MqttBrokerProvider<undefined> {
  readonly native = undefined;
  private _address: MqttBrokerAddress | undefined;

  static create(): MqttBrokerSetup<FakeBrokerProvider> {
    const factory: ProviderFactory<FakeBrokerProvider, MqttBrokerSetupOptions> = (o, n) =>
      new FakeBrokerProvider(n, o);
    return new MqttBrokerSetup(undefined, factory);
  }

  protected constructor(name: string | undefined, options: Readonly<MqttBrokerSetupOptions>) {
    super('fake', name, options.broker);
  }

  get address(): MqttBrokerAddress | undefined {
    return this._address;
  }

  listen(): Promise<MqttBrokerAddress> {
    calls.push('broker:listen');
    this._address = { host: this.host, port: this.port };
    return Promise.resolve(this._address);
  }

  close(): Promise<void> {
    calls.push('broker:close');
    this._address = undefined;
    return Promise.resolve();
  }
}

/** A broker that cannot serve its clients without what it depends on. */
class CriticalBrokerProvider extends FakeBrokerProvider {
  static override create(): MqttBrokerSetup<CriticalBrokerProvider> {
    const factory: ProviderFactory<CriticalBrokerProvider, MqttBrokerSetupOptions> = (o, n) =>
      new CriticalBrokerProvider(n, o);
    return new MqttBrokerSetup(undefined, factory);
  }

  override readonly isHealthCritical = true;
}

afterEach(() => {
  mqtts.$testReset();
  calls.length = 0;
});

describe('mqtt-broker area', () => {
  test('[mqtt-t71] the hosts do nothing without a broker', async () => {
    const host = new MqttBrokerHost();
    await host.start();
    await host.stop();
    testMatch.same(calls, []);
  });

  test('[mqtt-t72] the broker takes its options and checks the port', () => {
    assert.throws(
      () => FakeBrokerProvider.create().broker({ port: 70_000 }).attach(),
      testMatch.error({ code: 'leyyo.mqtt.invalid-options' }),
    );
    const broker = FakeBrokerProvider.create().broker({ port: 0, host: '127.0.0.1' }).attach();
    testMatch.same([broker.area, broker.port, broker.host], ['mqtt-broker', 0, '127.0.0.1']);
    assert.equal(provider.get(MqttBrokerProvider), broker);
    assert.equal(stereotypes.of(broker)?.kind, 'provider');
  });

  test('[mqtt-t73] the broker listens before the connections open and closes after them', async () => {
    const mqtt = MqttMemory.create('main').configure({}).attach();
    const brokerHost = new MqttBrokerHost();
    const host = new MqttHost();
    await brokerHost.start();
    await host.connect();
    await host.serve();
    assert.notEqual(provider.get(MqttBrokerProvider).address, undefined);
    assert.equal(mqtt.isConnected, true);
    await host.close();
    await brokerHost.stop();
    testMatch.same(calls, ['broker:listen', 'broker:close']);
    assert.equal(mqtt.isConnected, false);
  });

  test('[mqtt-t254] in an isolated worker the broker host never starts the broker, so a worker never binds its port', async () => {
    await testResets.$testRun();
    FakeBrokerProvider.create().broker({ port: 0 }).attach();
    const isWorker = vi.spyOn(isolated, 'isWorker', 'get').mockReturnValue(true);
    try {
      const host = new MqttBrokerHost();
      await host.start();
      assert.equal(provider.get(MqttBrokerProvider).address, undefined);
      testMatch.same(calls, []);
    } finally {
      isWorker.mockRestore();
    }
    await testResets.$testRun();
  });

  test('[mqtt-t74] the broker listens on 127.0.0.1 by default and knows loopback hosts', async () => {
    await testResets.$testRun();
    const broker = FakeBrokerProvider.create().broker({ port: 0 }).attach();
    testMatch.same(
      [broker.host, broker.isLoopback, broker.isAnonymousAllowed],
      ['127.0.0.1', true, false],
    );
    await testResets.$testRun();
    const exposed = FakeBrokerProvider.create().broker({ port: 0, host: '0.0.0.0' }).attach();
    assert.equal(exposed.isLoopback, false);
  });

  test('[mqtt-t75] the broker takes maxPacketBytes, 1 MiB by default, and checks it', async () => {
    await testResets.$testRun();
    assert.equal(
      FakeBrokerProvider.create().broker({ port: 0 }).attach().maxPacketBytes,
      1_048_576,
    );
    for (const maxPacketBytes of [0, 1.5, 268_435_456, Number.NaN]) {
      await testResets.$testRun();
      assert.throws(
        () => FakeBrokerProvider.create().broker({ port: 0, maxPacketBytes }).attach(),
        testMatch.error({ code: 'leyyo.mqtt.invalid-options' }),
      );
    }
    await testResets.$testRun();
    const broker = FakeBrokerProvider.create().broker({ port: 0, maxPacketBytes: 4096 }).attach();
    assert.equal(broker.maxPacketBytes, 4096);
  });

  test('[mqtt-t331] the broker host registers a non-critical health check of the broker, which fails while the broker does not listen', async () => {
    await testResets.$testRun();
    const broker = FakeBrokerProvider.create().broker({ port: 0 }).attach();
    const infra = testTool.infra();
    assert.equal(infra.checks.has('mqtt-broker-fake'), false);
    const host = new MqttBrokerHost();
    await host.start();
    const check = infra.checks.get('mqtt-broker-fake');
    assert.equal(check?.critical, false);
    const signal = new AbortController().signal;
    assert.equal(await check.check(signal), undefined);
    assert.equal(await broker.checkHealth(), undefined);
    // A second start registers nothing again.
    await host.start();
    await host.stop();
    await assert.rejects(
      check.check(signal),
      (e: unknown) =>
        e instanceof MqttUnavailableError &&
        e.params['connection'] === 'fake' &&
        e.params['op'] === 'listen',
    );
    await testResets.$testRun();
  });

  test('[mqtt-t365] the health check of a broker is critical only when its provider says so (isHealthCritical), and the criticality changes nothing in what the check answers', async () => {
    await testResets.$testRun();
    const plain = FakeBrokerProvider.create().broker({ port: 0 }).attach();
    assert.equal(plain.isHealthCritical, false);
    await testResets.$testRun();
    const broker = CriticalBrokerProvider.create().broker({ port: 0 }).attach();
    assert.equal(broker.isHealthCritical, true);
    const infra = testTool.infra();
    const host = new MqttBrokerHost();
    await host.start();
    const check = infra.checks.get('mqtt-broker-fake');
    assert.equal(check?.critical, true);
    const signal = new AbortController().signal;
    assert.equal(await check.check(signal), undefined);
    await host.stop();
    await assert.rejects(check.check(signal), (e: unknown) => e instanceof MqttUnavailableError);
    await testResets.$testRun();
  });
});
