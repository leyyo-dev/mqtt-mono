import { connect, type Server } from 'node:net';
import { afterEach, describe, onTestFinished, test } from 'vitest';
import { strict as assert } from 'node:assert';
import { testMatch } from '@leyyo/core/testing';
import { logger, provider, stereotypes, testResets } from '@leyyo/core';
import { MqttBrokerProvider } from '@leyyo/mqtt';
import { AedesProvider } from '@leyyo/mqtt-aedes';

afterEach(async () => {
  await testResets.$testRun();
});

describe('[2.1] the Aedes broker', () => {
  test('[2.1.1] listens on a free port, takes TCP clients and closes', async () => {
    const broker = AedesProvider.create().broker({ port: 0, host: '127.0.0.1' }).attach();
    assert.equal(provider.get(MqttBrokerProvider), broker);
    assert.equal(stereotypes.of(broker)?.sub, 'mqtt-broker');
    assert.equal(broker.address, undefined);
    const address = await broker.listen();
    onTestFinished(() => broker.close());
    assert.equal(await broker.listen(), address);
    assert.ok(address.port > 0);
    await new Promise<void>((resolve, reject) => {
      const socket = connect(address.port, address.host, () => {
        socket.end();
        resolve();
      });
      socket.once('error', reject);
    });
    await broker.close();
    assert.equal(broker.address, undefined);
    assert.equal(broker.native.closed, true);
    await assert.doesNotReject(broker.close());
  });

  test('[2.1.2] listens on 127.0.0.1 by default', () => {
    const broker = AedesProvider.create().broker({ port: 0 }).attach();
    assert.equal(broker.host, '127.0.0.1');
  });

  test('[2.1.3] refuses another host without authenticate, unless anonymous clients are allowed', async () => {
    assert.throws(
      () => AedesProvider.create().broker({ port: 0, host: '0.0.0.0' }).attach(),
      testMatch.error({ code: 'leyyo.mqtt.unauthenticated-broker' }),
    );
    const authenticated = AedesProvider.create('authenticated')
      .aedes({
        authenticate: (_client, _user, _password, done) => {
          done(null, true);
        },
      })
      .broker({ port: 0, host: '0.0.0.0' })
      .attach();
    assert.equal(authenticated.host, '0.0.0.0');
    await testResets.$testRun();
    const anonymous = AedesProvider.create('anonymous')
      .broker({ port: 0, host: '0.0.0.0', isAnonymousAllowed: true })
      .attach();
    assert.equal(anonymous.isAnonymousAllowed, true);
  });

  test('[2.1.4] a server error after the start is logged, not thrown', async () => {
    const broker = AedesProvider.create().broker({ port: 0 }).attach();
    await broker.listen();
    onTestFinished(() => broker.close());
    const lines = logger.$testCapture();
    const server = (broker as unknown as { _server: Server })._server;
    assert.doesNotThrow(() => server.emit('error', new Error('EMFILE')));
    testMatch.same(
      lines.map((l) => l.message),
      ['the MQTT broker server failed'],
    );
  });

  test('[2.1.5] a client error is logged without the client id', () => {
    const broker = AedesProvider.create().broker({ port: 0 }).attach();
    const lines = logger.$testCapture();
    broker.native.emit('clientError', { id: 'device-ab12' }, new Error('bad packet'));
    testMatch.same(
      lines.map((l) => l.message),
      ['an MQTT client failed'],
    );
    assert.ok(!JSON.stringify(lines).includes('device-ab12'));
  });

  test('[2.1.6] an error of the broker (its persistence) is logged, not thrown', () => {
    const broker = AedesProvider.create().broker({ port: 0 }).attach();
    const lines = logger.$testCapture();
    assert.doesNotThrow(() => broker.native.emit('error', new Error('persistence down')));
    testMatch.same(
      lines.map((l) => l.message),
      ['the MQTT broker failed'],
    );
  });
});
