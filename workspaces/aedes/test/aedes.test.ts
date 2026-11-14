import { connect, type Server } from 'node:net';
import { afterEach, describe, expect, it, onTestFinished } from 'vitest';
import { logger, provider, stereotypes, testResets } from '@leyyo/core';
import { MqttBrokerProvider } from '@leyyo/mqtt';
import { AedesProvider } from '@leyyo/mqtt-aedes';

afterEach(async () => {
  await testResets.$testRun();
});

describe('[2.1] the Aedes broker', () => {
  it('[2.1.1] listens on a free port, takes TCP clients and closes', async () => {
    const broker = AedesProvider.create().broker({ port: 0, host: '127.0.0.1' }).attach();
    expect(provider.get(MqttBrokerProvider)).toBe(broker);
    expect(stereotypes.of(broker)?.sub).toBe('mqtt-broker');
    expect(broker.address).toBeUndefined();
    const address = await broker.listen();
    onTestFinished(() => broker.close());
    expect(await broker.listen()).toBe(address);
    expect(address.port).toBeGreaterThan(0);
    await new Promise<void>((resolve, reject) => {
      const socket = connect(address.port, address.host, () => {
        socket.end();
        resolve();
      });
      socket.once('error', reject);
    });
    await broker.close();
    expect(broker.address).toBeUndefined();
    expect(broker.native.closed).toBe(true);
    await expect(broker.close()).resolves.toBeUndefined();
  });

  it('[2.1.2] listens on 127.0.0.1 by default', () => {
    const broker = AedesProvider.create().broker({ port: 0 }).attach();
    expect(broker.host).toBe('127.0.0.1');
  });

  it('[2.1.3] refuses another host without authenticate, unless anonymous clients are allowed', async () => {
    expect(() => AedesProvider.create().broker({ port: 0, host: '0.0.0.0' }).attach()).toThrow(
      expect.objectContaining({ code: 'leyyo.mqtt.unauthenticated-broker' }),
    );
    const authenticated = AedesProvider.create('authenticated')
      .aedes({
        authenticate: (_client, _user, _password, done) => {
          done(null, true);
        },
      })
      .broker({ port: 0, host: '0.0.0.0' })
      .attach();
    expect(authenticated.host).toBe('0.0.0.0');
    await testResets.$testRun();
    const anonymous = AedesProvider.create('anonymous')
      .broker({ port: 0, host: '0.0.0.0', isAnonymousAllowed: true })
      .attach();
    expect(anonymous.isAnonymousAllowed).toBe(true);
  });

  it('[2.1.4] a server error after the start is logged, not thrown', async () => {
    const broker = AedesProvider.create().broker({ port: 0 }).attach();
    await broker.listen();
    onTestFinished(() => broker.close());
    const lines = logger.$testCapture();
    const server = (broker as unknown as { _server: Server })._server;
    expect(() => server.emit('error', new Error('EMFILE'))).not.toThrow();
    expect(lines.map((l) => l.message)).toEqual(['the MQTT broker server failed']);
  });

  it('[2.1.5] a client error is logged without the client id', () => {
    const broker = AedesProvider.create().broker({ port: 0 }).attach();
    const lines = logger.$testCapture();
    broker.native.emit('clientError', { id: 'device-ab12' }, new Error('bad packet'));
    expect(lines.map((l) => l.message)).toEqual(['an MQTT client failed']);
    expect(JSON.stringify(lines)).not.toContain('device-ab12');
  });
});
