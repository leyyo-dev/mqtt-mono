import { afterEach, describe, expect, it } from 'vitest';
import { DeveloperError, stereotypes } from '@leyyo/core';
import { mqtts, MqttHost } from '@leyyo/mqtt';
import { MemoryMqtt } from '@leyyo/mqtt/testing';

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
  it('[3.1.1] finds an attached connection by its name, `default` without one', () => {
    const main = MemoryMqtt.create('main').attach();
    const unnamed = MemoryMqtt.create().attach();
    expect(mqtts.get('main')).toBe(main);
    expect(mqtts.get()).toBe(unnamed);
    expect(mqtts.find('other')).toBeUndefined();
    expect(mqtts.list()).toEqual([main, unnamed]);
  });

  it('[3.1.2] get throws for a missing name', () => {
    expect(codeOf(() => mqtts.get('other'))).toBe('leyyo.mqtt.not-found');
  });

  it('[3.1.3] refuses a second connection of the same name', () => {
    MemoryMqtt.create('main').attach();
    expect(codeOf(() => MemoryMqtt.create('main').attach())).toBe('leyyo.mqtt.duplicate-name');
  });
});

describe('[3.2] setup', () => {
  it('[3.2.1] each setup method is called once and a setup is attached once', () => {
    const setup = MemoryMqtt.create('a').mqtt({ prefix: 'dev' });
    expect(codeOf(() => setup.mqtt({ prefix: 'prod' }))).toBe('leyyo.mqtt.repeated-option');
    setup.attach();
    expect(codeOf(() => setup.attach())).toBe('leyyo.mqtt.attached');
  });

  it('[3.2.2] checks the name and the prefix', () => {
    expect(codeOf(() => MemoryMqtt.create('Main').attach())).toBe('leyyo.mqtt.invalid-name');
    expect(codeOf(() => MemoryMqtt.create('b').mqtt({ prefix: 'a/b' }).attach())).toBe(
      'leyyo.mqtt.invalid-prefix',
    );
  });
});

describe('[3.3] host', () => {
  it('[3.3.1] opens every connection at bootstrap and closes them at shutdown', async () => {
    const one = MemoryMqtt.create('one').attach();
    const two = MemoryMqtt.create('two').attach();
    const host = new MqttHost();
    await host.connect();
    expect([one.isConnected, two.isConnected]).toEqual([true, true]);
    await host.close();
    expect([one.isConnected, two.isConnected]).toEqual([false, false]);
  });

  it('[3.3.2] a setup never attached stops the bootstrap', async () => {
    MemoryMqtt.create('lost');
    await expect(new MqttHost().connect()).rejects.toThrow(DeveloperError);
  });
});

describe('[3.4] stereotype', () => {
  it('[3.4.1] an attached connection is an `mqtt` with its driver as the sub-kind', () => {
    const main = MemoryMqtt.create('main').attach();
    expect(stereotypes.of(main)?.kind).toBe('mqtt');
    expect(stereotypes.of(main)?.sub).toBe('memory');
  });
});
