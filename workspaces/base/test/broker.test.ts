import { afterEach, describe, expect, it } from 'vitest';
import { provider, stereotypes, testResets, type ProviderFactory } from '@leyyo/core';
import {
  MqttBrokerHost,
  MqttBrokerProvider,
  MqttBrokerSetup,
  MqttHost,
  mqtts,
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

afterEach(() => {
  mqtts.$testReset();
  calls.length = 0;
});

describe('[10.1] mqtt-broker area', () => {
  it('[10.1.1] the hosts do nothing without a broker', async () => {
    const host = new MqttBrokerHost();
    await host.start();
    await host.stop();
    expect(calls).toEqual([]);
  });

  it('[10.1.2] the broker takes its options and checks the port', () => {
    expect(() => FakeBrokerProvider.create().broker({ port: 70_000 }).attach()).toThrow(
      expect.objectContaining({ code: 'leyyo.mqtt.invalid-options' }),
    );
    const broker = FakeBrokerProvider.create().broker({ port: 0, host: '127.0.0.1' }).attach();
    expect([broker.area, broker.port, broker.host]).toEqual(['mqtt-broker', 0, '127.0.0.1']);
    expect(provider.get(MqttBrokerProvider)).toBe(broker);
    expect(stereotypes.of(broker)?.kind).toBe('provider');
  });

  it('[10.1.3] the broker listens before the connections open and closes after them', async () => {
    const mqtt = MqttMemory.create('main').configure({}).attach();
    const brokerHost = new MqttBrokerHost();
    const host = new MqttHost();
    await brokerHost.start();
    await host.connect();
    expect(provider.get(MqttBrokerProvider).address).toBeDefined();
    expect(mqtt.isConnected).toBe(true);
    await host.close();
    await brokerHost.stop();
    expect(calls).toEqual(['broker:listen', 'broker:close']);
    expect(mqtt.isConnected).toBe(false);
  });

  it('[10.1.4] the broker listens on 127.0.0.1 by default and knows loopback hosts', async () => {
    await testResets.$testRun();
    const broker = FakeBrokerProvider.create().broker({ port: 0 }).attach();
    expect([broker.host, broker.isLoopback, broker.isAnonymousAllowed]).toEqual([
      '127.0.0.1',
      true,
      false,
    ]);
    await testResets.$testRun();
    const exposed = FakeBrokerProvider.create().broker({ port: 0, host: '0.0.0.0' }).attach();
    expect(exposed.isLoopback).toBe(false);
  });
});
