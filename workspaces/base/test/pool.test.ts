import { afterEach, describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
import { testMatch } from '@leyyo/core/testing';
import { stereotypes } from '@leyyo/core';
import { mqtts, MqttHost } from '@leyyo/mqtt';
import { MqttMemory, mqttTesting } from '@leyyo/mqtt/testing';

/** Runs both start hooks of the host, as the lifecycle does (`@OnBootstrap`, then `@OnServe`). */
async function startHost(host: MqttHost): Promise<void> {
  await host.connect();
  await host.serve();
}

afterEach(() => {
  mqtts.$testReset();
});

describe('pool', () => {
  test('[mqtt-t129] finds an attached connection by its name, `main` without one', () => {
    const main = MqttMemory.create().configure({}).attach();
    const events = MqttMemory.create('events').configure({}).attach();
    assert.equal(main.name, 'main');
    assert.equal(mqtts.get('main'), main);
    assert.equal(mqtts.get(), main);
    assert.equal(mqtts.find(), main);
    assert.equal(mqtts.get('events'), events);
    assert.equal(mqtts.find('other'), undefined);
    testMatch.same(mqtts.list(), [main, events]);
  });
});

describe('setup', () => {
  test('[mqtt-t130] each setup method is called once', () => {
    const setup = MqttMemory.create('a').configure({ prefix: 'dev' });
    assert.equal(
      mqttTesting.codeOf(() => setup.configure({ prefix: 'prod' })),
      'leyyo.core.setup.repeated-option',
    );
  });

  test('[mqtt-t131] checks the prefix', () => {
    assert.equal(
      mqttTesting.codeOf(() => MqttMemory.create('b').configure({ prefix: 'a/b' }).attach()),
      'leyyo.mqtt.invalid-prefix',
    );
  });

  test('[mqtt-t132] the memory connection has no config: a config source is refused', () => {
    assert.equal(
      mqttTesting.codeOf(() => MqttMemory.create('conf').configure('leyyo.mqtt.Nothing').attach()),
      'leyyo.core.config.no-config',
    );
  });

  test('[mqtt-t133] create() and create("main") are the same name', () => {
    MqttMemory.create().configure({}).attach();
    assert.equal(
      mqttTesting.codeOf(() => MqttMemory.create('main').configure({}).attach()),
      'leyyo.mqtt.duplicate-name',
    );
  });

  test('[mqtt-t134] $leyyo.build() makes a connection outside the pool, and the start goes on', async () => {
    const own = MqttMemory.create('owned').configure({}).$leyyo.build();
    assert.equal(own.name, 'owned');
    assert.equal(mqtts.find('owned'), undefined);
    await assert.doesNotReject(startHost(new MqttHost()));
  });
});

describe('host', () => {
  test('[mqtt-t135] a setup left without attach() is attached at the bootstrap', async () => {
    MqttMemory.create('later').configure({});
    await startHost(new MqttHost());
    assert.equal(mqtts.get('later').name, 'later');
  });
});

describe('stereotype', () => {
  test('[mqtt-t136] an attached connection is an `mqtt` with its driver as the sub-kind', () => {
    const main = MqttMemory.create('main').configure({}).attach();
    assert.equal(stereotypes.of(main)?.kind, 'mqtt');
    assert.equal(stereotypes.of(main)?.sub, 'memory');
  });
});
