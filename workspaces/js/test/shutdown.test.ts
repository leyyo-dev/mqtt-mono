import { once } from 'node:events';
import { createServer, type Socket } from 'node:net';
import { strict as assert } from 'node:assert';
import { afterEach, test, vi } from 'vitest';
import { MqttUnavailableError, mqtts } from '@leyyo/mqtt';
import { MqttJs } from '@leyyo/mqtt-js';

afterEach(() => {
  mqtts.$testReset();
});

test('[mqtt-t257] shutdown closes the MQTT socket when the broker withholds PUBACK', async () => {
  const result = await verifyShutdown(false);
  assert.equal(result.isGraceful, false);
  assert.equal(result.publishFailed, true);
});

test('[mqtt-t258] a timely PUBACK preserves graceful MQTT disconnect', async () => {
  const result = await verifyShutdown(true);
  assert.equal(result.isGraceful, true);
  assert.equal(result.publishFailed, false);
});

async function verifyShutdown(
  brokerAcknowledges: boolean,
): Promise<{ isGraceful: boolean; publishFailed: boolean }> {
  const sockets = new Set<Socket>();
  const published = Promise.withResolvers<Socket>();
  let isGraceful = false;
  const server = createServer((socket) => {
    sockets.add(socket);
    socket.on('close', () => {
      sockets.delete(socket);
    });
    socket.once('data', () => {
      socket.on('data', (data) => {
        if (data[0] === 0xe0) {
          isGraceful = true;
        } else {
          published.resolve(socket);
        }
      });
      socket.write(Buffer.from([0x20, 0x02, 0x00, 0x00]));
    });
  });
  const listening = once(server, 'listening');
  server.listen(0, '127.0.0.1');
  await listening;
  const address = server.address();
  assert.ok(address !== null && typeof address !== 'string');
  const mqtt = MqttJs.create('no-puback')
    .configure({
      url: `mqtt://127.0.0.1:${String(address.port)}`,
      protocolVersion: 4,
      reconnectPeriodMs: 0,
      keepaliveSeconds: 0,
      callTimeoutMs: 1000,
    })
    .attach();
  try {
    await mqtt.connect();
    const publish = mqtt.publish('orders/created', { data: 1, qos: 1 }).catch((e: unknown) => e);
    const socket = await published.promise;
    const pending = Object.keys(mqtt.native.outgoing);
    assert.equal(pending.length, 1);
    const closing = mqtt.close(brokerAcknowledges ? 1000 : 80);
    if (brokerAcknowledges) {
      await vi.waitFor(() => {
        assert.equal(mqtt.isConnected, false);
      });
      const puback = Buffer.from([0x40, 0x02, 0x00, 0x00]);
      puback.writeUInt16BE(Number(pending[0]), 2);
      socket.write(puback);
    }
    await closing;
    await vi.waitFor(
      () => {
        assert.equal(sockets.size, 0);
      },
      { timeout: 500 },
    );
    return { isGraceful, publishFailed: (await publish) instanceof Error };
  } finally {
    for (const socket of sockets) {
      socket.destroy();
    }
    await new Promise<void>((resolve) => {
      server.close(() => {
        resolve();
      });
    });
  }
}

test('[mqtt-t262] shutdown closes the MQTT socket before CONNACK', async () => {
  const request = Promise.withResolvers<Socket>();
  const server = createServer((socket) => {
    socket.once('data', () => {
      request.resolve(socket);
    });
  });
  const listening = once(server, 'listening');
  server.listen(0, '127.0.0.1');
  await listening;
  const address = server.address();
  assert.ok(address !== null && typeof address !== 'string');
  const mqtt = MqttJs.create('no-connack')
    .configure({
      url: `mqtt://127.0.0.1:${String(address.port)}`,
      protocolVersion: 4,
      callTimeoutMs: 0,
    })
    .attach();
  const connecting = mqtt.connect().catch((e: unknown) => e);
  const socket = await request.promise;
  try {
    await mqtt.close(80);
    await vi.waitFor(
      () => {
        assert.equal(socket.destroyed, true);
      },
      { timeout: 500 },
    );
    assert.ok((await connecting) instanceof MqttUnavailableError);
    assert.equal(mqtt.isConnected, false);
  } finally {
    socket.destroy();
    await new Promise<void>((resolve) => {
      server.close(() => {
        resolve();
      });
    });
    await connecting;
  }
});

test('[mqtt-t272] a close of MQTT.js without a signal ends gracefully, with no time limit of its own', async () => {
  const sockets = new Set<Socket>();
  let isGraceful = false;
  const server = createServer((socket) => {
    sockets.add(socket);
    socket.on('close', () => {
      sockets.delete(socket);
    });
    socket.once('data', () => {
      socket.on('data', (data) => {
        if (data[0] === 0xe0) {
          isGraceful = true;
        }
      });
      socket.write(Buffer.from([0x20, 0x02, 0x00, 0x00]));
    });
  });
  const listening = once(server, 'listening');
  server.listen(0, '127.0.0.1');
  await listening;
  const address = server.address();
  assert.ok(address !== null && typeof address !== 'string');
  const mqtt = MqttJs.create('unbounded-close')
    .configure({
      url: `mqtt://127.0.0.1:${String(address.port)}`,
      protocolVersion: 4,
      reconnectPeriodMs: 0,
      keepaliveSeconds: 0,
      callTimeoutMs: 0,
    })
    .attach();
  const timeout = vi.spyOn(AbortSignal, 'timeout');
  try {
    await mqtt.connect();
    await (mqtt as unknown as { disconnect(signal?: AbortSignal): Promise<void> }).disconnect();
    await vi.waitFor(() => {
      assert.equal(isGraceful, true);
    });
    assert.equal(timeout.mock.calls.length, 0);
    assert.equal(mqtt.isConnected, false);
  } finally {
    timeout.mockRestore();
    for (const socket of sockets) {
      socket.destroy();
    }
    await new Promise<void>((resolve) => {
      server.close(() => {
        resolve();
      });
    });
  }
});
