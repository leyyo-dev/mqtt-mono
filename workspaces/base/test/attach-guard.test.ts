import { afterEach, describe, expect, it } from 'vitest';
import { Container, Injectable, packageGuard } from '@leyyo/core';
import { mqtts } from '@leyyo/mqtt';
import { MqttMemory } from '@leyyo/mqtt/testing';
import { attachHere } from './fixtures/attacher.ts';

afterEach(() => {
  mqtts.$testReset();
  packageGuard.$testReset('@test/attacher');
});

describe('[6.1] only the application attaches (prv.6.5, prv.6.6)', () => {
  it('[6.1.1] an attach while the container creates an instance is refused', () => {
    @Injectable()
    class Opener {
      readonly opened = MqttMemory.create('in-ctor').configure({}).attach();
    }
    expect(() => new Container().get(Opener)).toThrow(
      expect.objectContaining({ code: 'leyyo.core.pool.attach-in-construction' }),
    );
  });

  it('[6.1.2] an attach from the code of another package is refused', () => {
    packageGuard.register(
      '@test/attacher',
      new URL('./fixtures/attacher.ts', import.meta.url).href,
    );
    expect(() => attachHere(MqttMemory.create('from-lib').configure({}))).toThrow(
      expect.objectContaining({ code: 'leyyo.core.pool.attach-from-package' }),
    );
  });
});
