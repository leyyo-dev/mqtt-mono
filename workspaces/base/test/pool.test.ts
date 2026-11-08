import { afterEach, describe, expect, it } from 'vitest';
import { DeveloperError, stereotypes } from '@leyyo/core';
import { mqtts, MqttHost } from '@leyyo/mqtt';
import { MqttMemory } from '@leyyo/mqtt/testing';

/** The key of a developer error, or `undefined` for anything else. */
function codeOf(call: () => unknown): string | undefined {
  try {
    call();
  } catch (e) {
    return e instanceof DeveloperError ? e.code : undefined;
  }
  return undefined;
}

afterEach(() => {
  mqtts.$testReset();
});

describe('[3.1] pool', () => {
  it('[3.1.1] finds an attached connection by its name, `main` without one', () => {
    const main = MqttMemory.create().configure({}).attach();
    const events = MqttMemory.create('events').configure({}).attach();
    expect(main.name).toBe('main');
    expect(mqtts.get('main')).toBe(main);
    expect(mqtts.get()).toBe(main);
    expect(mqtts.find()).toBe(main);
    expect(mqtts.get('events')).toBe(events);
    expect(mqtts.find('other')).toBeUndefined();
    expect(mqtts.list()).toEqual([main, events]);
  });

  it('[3.1.2] get throws for a missing name', () => {
    expect(codeOf(() => mqtts.get('other'))).toBe('leyyo.mqtt.not-found');
  });

  it('[3.1.3] refuses a second connection of the same name', () => {
    MqttMemory.create('main').configure({}).attach();
    expect(codeOf(() => MqttMemory.create('main').configure({}).attach())).toBe(
      'leyyo.mqtt.duplicate-name',
    );
  });
});

describe('[3.2] setup', () => {
  it('[3.2.1] each setup method is called once and a setup is attached once', () => {
    const setup = MqttMemory.create('a').configure({ prefix: 'dev' });
    expect(codeOf(() => setup.configure({ prefix: 'prod' }))).toBe('leyyo.mqtt.repeated-option');
    setup.attach();
    expect(codeOf(() => setup.attach())).toBe('leyyo.mqtt.attached');
  });

  it('[3.2.2] checks the name and the prefix', () => {
    expect(codeOf(() => MqttMemory.create('Main').configure({}).attach())).toBe(
      'leyyo.mqtt.invalid-name',
    );
    expect(codeOf(() => MqttMemory.create('b').configure({ prefix: 'a/b' }).attach())).toBe(
      'leyyo.mqtt.invalid-prefix',
    );
  });

  it('[3.2.3] .configure(...) is required', () => {
    expect(codeOf(() => MqttMemory.create('bare').attach())).toBe('leyyo.mqtt.missing-options');
  });

  it('[3.2.4] the memory connection has no config: a config source is refused', () => {
    expect(codeOf(() => MqttMemory.create('conf').configure('leyyo.mqtt.Nothing').attach())).toBe(
      'leyyo.mqtt.no-config',
    );
  });

  it('[3.2.5] create() and create("main") are the same name', () => {
    MqttMemory.create().configure({}).attach();
    expect(codeOf(() => MqttMemory.create('main').configure({}).attach())).toBe(
      'leyyo.mqtt.duplicate-name',
    );
  });

  it('[3.2.6] $leyyo.build() makes a connection outside the pool, and the start goes on', async () => {
    const own = MqttMemory.create('owned').configure({}).$leyyo.build();
    expect(own.name).toBe('owned');
    expect(mqtts.find('owned')).toBeUndefined();
    await expect(new MqttHost().connect()).resolves.toBeUndefined();
  });
});

describe('[3.3] host', () => {
  it('[3.3.1] opens every connection at bootstrap and closes them at shutdown', async () => {
    const one = MqttMemory.create('one').configure({}).attach();
    const two = MqttMemory.create('two').configure({}).attach();
    const host = new MqttHost();
    await host.connect();
    expect([one.isConnected, two.isConnected]).toEqual([true, true]);
    await host.close();
    expect([one.isConnected, two.isConnected]).toEqual([false, false]);
  });

  it('[3.3.2] a setup left without attach() is attached at the bootstrap', async () => {
    MqttMemory.create('later').configure({});
    await new MqttHost().connect();
    expect(mqtts.get('later').name).toBe('later');
  });
});

describe('[3.4] stereotype', () => {
  it('[3.4.1] an attached connection is an `mqtt` with its driver as the sub-kind', () => {
    const main = MqttMemory.create('main').configure({}).attach();
    expect(stereotypes.of(main)?.kind).toBe('mqtt');
    expect(stereotypes.of(main)?.sub).toBe('memory');
  });
});
