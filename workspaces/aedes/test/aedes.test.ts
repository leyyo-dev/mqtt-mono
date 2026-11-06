import { connect } from 'node:net';
import { describe, expect, it } from 'vitest';
import { provider, stereotypes } from '@leyyo/core';
import { MqttBrokerProvider } from '@leyyo/mqtt';
import { AedesProvider } from '@leyyo/mqtt-aedes';

describe('[2.1] the Aedes broker', () => {
  it('[2.1.1] listens on a free port, takes TCP clients and closes', async () => {
    const broker = AedesProvider.create().broker({ port: 0, host: '127.0.0.1' }).attach();
    expect(provider.get(MqttBrokerProvider)).toBe(broker);
    expect(stereotypes.of(broker)?.sub).toBe('mqtt-broker');
    expect(broker.address).toBeUndefined();
    const address = await broker.listen();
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
});
