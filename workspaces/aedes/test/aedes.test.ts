import { once } from 'node:events';
import { connect, createServer, type Server } from 'node:net';
import { afterEach, describe, onTestFinished, test, vi } from 'vitest';
import { strict as assert } from 'node:assert';
import { testMatch } from '@leyyo/core/testing';
import { logger, provider, stereotypes, testResets } from '@leyyo/core';
import { MqttBrokerProvider } from '@leyyo/mqtt';
import { AedesProvider } from '@leyyo/mqtt-aedes';
import { WebSocket } from 'ws';

/** An MQTT 3.1.1 CONNECT with a clean session and the client id `ws`. */
const CONNECT = Buffer.from([
  0x10, 14, 0, 4, 0x4d, 0x51, 0x54, 0x54, 4, 2, 0, 60, 0, 2, 0x77, 0x73,
]);

afterEach(async () => {
  await testResets.$testRun();
});

describe('the Aedes broker', () => {
  test('[mqtt-t28] listens on a free port, takes TCP clients and closes', async () => {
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

  test('[mqtt-t284] with wsPort it takes MQTT over WebSocket on a second port, and only the mqtt subprotocol', async () => {
    const broker = AedesProvider.create().broker({ port: 0, wsPort: 0 }).attach();
    assert.equal(broker.wsPort, 0);
    const address = await broker.listen();
    onTestFinished(() => broker.close());
    assert.ok(address.wsPort !== undefined && address.wsPort > 0);
    assert.notEqual(address.wsPort, address.port);
    const url = `ws://${address.host}:${String(address.wsPort)}`;
    const socket = new WebSocket(url, ['mqtt']);
    await once(socket, 'open');
    assert.equal(socket.protocol, 'mqtt');
    // The broker writes a packet in parts, each a message of its own.
    const answer: number[] = [];
    const answered = new Promise<void>((resolve) => {
      socket.on('message', (data: Buffer) => {
        answer.push(...data);
        if (answer.length >= 4) {
          resolve();
        }
      });
    });
    socket.send(CONNECT);
    await answered;
    // CONNACK, accepted.
    testMatch.same(answer, [0x20, 2, 0, 0]);
    assert.equal(broker.native.connectedClients, 1);
    // A client that names no MQTT subprotocol is closed.
    const plain = new WebSocket(url);
    const [code] = (await once(plain, 'close')) as [number];
    assert.equal(code, 1002);
    // Anything but an upgrade is answered 426.
    assert.equal((await fetch(`http://${address.host}:${String(address.wsPort)}/`)).status, 426);
    const closed = once(socket, 'close');
    await broker.close();
    await closed;
    assert.equal(broker.address, undefined);
  });

  test('[mqtt-t285] a wsPort that is no port, or the port of the broker itself, is a developer error', () => {
    for (const wsPort of [-1, 1.5, 70_000, 1883]) {
      assert.throws(
        () => AedesProvider.create().broker({ port: 1883, wsPort }).attach(),
        testMatch.error({ code: 'leyyo.mqtt.invalid-options' }),
      );
    }
  });

  test('[mqtt-t264] a failed port bind closes Aedes and permits a retry', async () => {
    const blocker = createServer();
    const listening = once(blocker, 'listening');
    blocker.listen(0, '127.0.0.1');
    await listening;
    const address = blocker.address();
    assert.ok(address !== null && typeof address !== 'string');
    const broker = AedesProvider.create().broker({ port: address.port }).attach();
    try {
      await assert.rejects(broker.listen(), { code: 'EADDRINUSE' });
      assert.equal(broker.native.closed, true);
      assert.equal(broker.address, undefined);
    } finally {
      await new Promise<void>((resolve) => {
        blocker.close(() => {
          resolve();
        });
      });
      if (!broker.native.closed) {
        await new Promise<void>((resolve) => {
          broker.native.close(resolve);
        });
      }
    }
    try {
      const [first, second] = await Promise.all([broker.listen(), broker.listen()]);
      assert.equal(first, second);
      assert.equal(first.port, address.port);
      await new Promise<void>((resolve, reject) => {
        broker.native.publish(
          {
            cmd: 'publish',
            topic: 'orders/created',
            payload: Buffer.from('ok'),
            qos: 0,
            dup: false,
            retain: false,
          },
          (error?: Error | null) => {
            if (error == null) {
              resolve();
            } else {
              reject(error);
            }
          },
        );
      });
    } finally {
      await broker.close();
    }
  });

  test('[mqtt-t265] shutdown terminates a TCP client that never sends CONNECT', async () => {
    const broker = AedesProvider.create()
      .aedes({ connectTimeout: 5000 })
      .broker({ port: 0 })
      .attach();
    const address = await broker.listen();
    const server = (broker as unknown as { _server: Server })._server;
    const accepted = once(server, 'connection');
    const socket = connect(address.port, address.host);
    const socketErrors: string[] = [];
    socket.on('error', (error: NodeJS.ErrnoException) => {
      socketErrors.push(error.code ?? error.message);
    });
    await accepted;
    const closing = broker.close();
    try {
      await vi.waitFor(
        () => {
          assert.equal(socket.destroyed, true);
        },
        { timeout: 500 },
      );
      await closing;
      assert.ok(socketErrors.every((code) => code === 'ECONNRESET'));
    } finally {
      socket.destroy();
      await closing;
    }
  });

  test('[mqtt-t266] a close in the same turn as listen leaves no listening port', async () => {
    const broker = AedesProvider.create().broker({ port: 0 }).attach();
    const starting = broker.listen();
    const closing = broker.close();
    try {
      await Promise.all([starting, closing]);
      assert.equal(broker.address, undefined);
      assert.equal(broker.native.closed, true);
    } finally {
      await broker.close();
    }
  });

  test('[mqtt-t29] listens on 127.0.0.1 by default', () => {
    const broker = AedesProvider.create().broker({ port: 0 }).attach();
    assert.equal(broker.host, '127.0.0.1');
  });

  test('[mqtt-t30] refuses another host without authenticate, unless anonymous clients are allowed', async () => {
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

  test('[mqtt-t31] a server error after the start is logged, not thrown', async () => {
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

  test('[mqtt-t32] a client error is logged without the client id', () => {
    const broker = AedesProvider.create().broker({ port: 0 }).attach();
    const lines = logger.$testCapture();
    broker.native.emit('clientError', { id: 'device-ab12' }, new Error('bad packet'));
    testMatch.same(
      lines.map((l) => l.message),
      ['an MQTT client failed'],
    );
    assert.ok(!JSON.stringify(lines).includes('device-ab12'));
  });

  test('[mqtt-t33] an error of the broker (its persistence) is logged, not thrown', () => {
    const broker = AedesProvider.create().broker({ port: 0 }).attach();
    const lines = logger.$testCapture();
    assert.doesNotThrow(() => broker.native.emit('error', new Error('persistence down')));
    testMatch.same(
      lines.map((l) => l.message),
      ['the MQTT broker failed'],
    );
  });

  test('[mqtt-t34] a packet over maxPacketBytes closes the connection before it is buffered, also before the client is authenticated', async () => {
    let authenticated = 0;
    const broker = AedesProvider.create()
      .aedes({
        authenticate: (_client, _user, _password, done) => {
          authenticated++;
          done(null, true);
        },
      })
      .broker({ port: 0, maxPacketBytes: 1024 })
      .attach();
    const address = await broker.listen();
    onTestFinished(() => broker.close());
    const lines = logger.$testCapture();
    // A CONNECT whose remaining length says 200 MB: only its fixed header is sent.
    const socket = connect(address.port, address.host);
    let received = 0;
    socket.on('data', (chunk: Buffer) => {
      received += chunk.length;
    });
    await new Promise<void>((resolve, reject) => {
      socket.once('connect', () => {
        socket.write(Buffer.from([0x10, 0x80, 0x80, 0xe4, 0x5f]));
      });
      socket.once('close', () => {
        resolve();
      });
      socket.once('error', reject);
    });
    testMatch.same(
      lines.map((l) => l.message),
      ['an MQTT client sent a packet over maxPacketBytes; its connection is closed'],
    );
    testMatch.like(lines[0]?.fields, { length: 200867840, maxPacketBytes: 1024 });
    testMatch.same([authenticated, received], [0, 0]);
  });

  test('[mqtt-t35] packets within maxPacketBytes pass, split over chunks or several in one', async () => {
    const broker = AedesProvider.create().broker({ port: 0, maxPacketBytes: 64 }).attach();
    const address = await broker.listen();
    onTestFinished(() => broker.close());
    const lines = logger.$testCapture();
    const socket = connect(address.port, address.host);
    onTestFinished(() => {
      socket.destroy();
    });
    const answers: Buffer[] = [];
    // CONNECT (MQTT 3.1.1, client id "a", keep-alive 0), then PINGREQ twice in one write.
    const connectPacket = Buffer.from([
      0x10, 0x0d, 0x00, 0x04, 0x4d, 0x51, 0x54, 0x54, 0x04, 0x02, 0x00, 0x00, 0x00, 0x01, 0x61,
    ]);
    await new Promise<void>((resolve, reject) => {
      socket.on('data', (chunk: Buffer) => {
        answers.push(chunk);
        // CONNACK (4 bytes) and two PINGRESP (2 bytes each).
        if (Buffer.concat(answers).length >= 8) {
          resolve();
        }
      });
      socket.once('error', reject);
      socket.once('connect', () => {
        socket.write(connectPacket.subarray(0, 3));
        setImmediate(() => {
          socket.write(
            Buffer.concat([connectPacket.subarray(3), Buffer.from([0xc0, 0x00, 0xc0, 0x00])]),
          );
        });
      });
    });
    testMatch.same([...Buffer.concat(answers)], [0x20, 0x02, 0x00, 0x00, 0xd0, 0x00, 0xd0, 0x00]);
    testMatch.same(lines, []);
  });
});
