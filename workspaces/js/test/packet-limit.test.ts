import { once } from 'node:events';
import { createServer, type Socket } from 'node:net';
import { strict as assert } from 'node:assert';
import { afterEach, describe, test, vi } from 'vitest';
import { provider } from '@leyyo/core';
import { testTool } from '@leyyo/core/testing';
import { MqttMessageTooLargeError, MqttPublishRefusedError, mqtts } from '@leyyo/mqtt';
import { AedesProvider } from '@leyyo/mqtt-aedes';
import { MqttJs } from '@leyyo/mqtt-js';

afterEach(() => {
  vi.useRealTimers();
  vi.restoreAllMocks();
  mqtts.$testReset();
  provider.$testReset();
});

/** A broker that takes packets of 1000 bytes and a client on MQTT 3.1.1, which cannot learn it. */
async function limited(maxPacketBytes?: number): Promise<{
  readonly mqtt: MqttJs;
  readonly closes: () => number;
  readonly close: () => Promise<void>;
}> {
  const broker = AedesProvider.create()
    .broker({ port: 0, host: '127.0.0.1', maxPacketBytes: 1000 })
    .attach();
  const { port } = await broker.listen();
  const mqtt = MqttJs.create('limited')
    .configure({
      url: `mqtt://127.0.0.1:${String(port)}`,
      protocolVersion: 4,
      reconnectPeriodMs: 20,
      callTimeoutMs: 5000,
      ...(maxPacketBytes === undefined ? {} : { maxPacketBytes }),
    })
    .attach();
  await mqtt.connect();
  let closes = 0;
  mqtt.native.on('close', () => {
    closes++;
  });
  return {
    mqtt,
    closes: () => closes,
    close: async () => {
      await mqtt.close();
      await broker.close();
    },
  };
}

/** A server on MQTT 5 that announces `limitBytes` and keeps the bytes sent after the CONNECT. */
async function announcing(limitBytes: number): Promise<{
  readonly url: string;
  readonly received: () => number;
  readonly close: () => void;
}> {
  let received = 0;
  const sockets = new Set<Socket>();
  const server = createServer((socket) => {
    sockets.add(socket);
    socket.once('data', () => {
      socket.on('data', (data) => {
        received += data.length;
      });
      const limit = Buffer.alloc(4);
      limit.writeUInt32BE(limitBytes);
      socket.write(Buffer.concat([Buffer.from([0x20, 0x08, 0x00, 0x00, 0x05, 0x27]), limit]));
    });
  });
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  const address = server.address();
  assert.ok(address !== null && typeof address !== 'string');
  return {
    url: `mqtt://127.0.0.1:${String(address.port)}`,
    received: () => received,
    close: () => {
      sockets.forEach((s) => s.destroy());
      server.close();
    },
  };
}

/** Moves the clock past the time a message is kept once the server closed on it `count` times. */
async function passKeepTime(closes: () => number, count: number): Promise<void> {
  await testTool.until(() => closes() >= count);
  vi.advanceTimersByTime(120_000);
}

describe('the packet limit of the server', () => {
  test('[mqtt-t384] a message the server closes the connection on is given up; the connection works again', async () => {
    vi.useFakeTimers({ toFake: ['performance'] });
    const { mqtt, closes, close } = await limited();
    try {
      const refused = assert.rejects(
        mqtt.publish('readings/big', { data: Buffer.alloc(998), qos: 1 }),
        MqttPublishRefusedError,
      );
      await passKeepTime(closes, 2);
      await refused;
      await testTool.settle(200);
      const before = closes();
      await mqtt.publish('readings/small', { data: Buffer.alloc(10), qos: 1 });
      await testTool.settle(200);
      assert.equal(closes(), before);
      assert.equal(mqtt.isConnected, true);
    } finally {
      await close();
    }
  });

  test('[mqtt-t385] with maxPacketBytes the message fails before it is sent, and the connection stays', async () => {
    const { mqtt, closes, close } = await limited(1000);
    try {
      await assert.rejects(
        mqtt.publish('readings/big', { data: Buffer.alloc(998), qos: 1 }),
        MqttMessageTooLargeError,
      );
      await mqtt.publish('readings/fits', { data: Buffer.alloc(400), qos: 1 });
      assert.equal(closes(), 0);
    } finally {
      await close();
    }
  });

  test('[mqtt-t386] the limit a server announces on MQTT 5 is compared with the whole packet', async () => {
    const message = {
      data: Buffer.alloc(300),
      qos: 0 as const,
      headers: { 'device-kind': 'ölçer' },
    };
    const send = async (limitBytes: number): Promise<number> => {
      const server = await announcing(limitBytes);
      const mqtt = MqttJs.create(`announced-${String(limitBytes)}`)
        .configure({ url: server.url, keepaliveSeconds: 0, reconnectPeriodMs: 0 })
        .attach();
      try {
        await mqtt.connect();
        const idle = server.received();
        await mqtt.publish('readings/ölçüm', message);
        await testTool.settle(50);
        return server.received() - idle;
      } finally {
        await mqtt.close();
        server.close();
      }
    };
    const bytes = await send(100_000);
    assert.ok(bytes > 300, String(bytes));
    assert.equal(await send(bytes), bytes);
    await assert.rejects(send(bytes - 1), (e: unknown) => {
      assert.ok(e instanceof MqttMessageTooLargeError);
      assert.ok(e.message.includes(String(bytes)), e.message);
      return true;
    });
  });

  test('[mqtt-t387] a message a handler published and the server closes on is given up and logged; an acknowledged one logs nothing', async () => {
    const errors: string[] = [];
    vi.spyOn(console, 'error').mockImplementation((line: string) => {
      errors.push(line);
    });
    vi.useFakeTimers({ toFake: ['performance'] });
    const { mqtt, closes, close } = await limited();
    try {
      let handled = 0;
      await mqtt.subscribe<number>({
        filters: 'readings/asked',
        handler: async (m) => {
          await mqtt.publish('readings/answer', { data: 'x'.repeat(m.data), qos: 1 });
          handled++;
        },
      });
      await mqtt.publish('readings/asked', { data: 10, qos: 1 });
      await testTool.until(() => handled === 1);
      await testTool.settle(100);
      assert.equal(errors.length, 0, errors.join('\n'));
      await mqtt.publish('readings/asked', { data: 2000, qos: 1 });
      await passKeepTime(closes, 2);
      await testTool.until(() => errors.some((l) => l.includes('was given up')));
      await testTool.until(() => mqtt.isConnected);
      await testTool.settle(100);
      assert.ok(errors.some((l) => l.includes('MqttPublishRefusedError')));
      await mqtt.publish('readings/asked', { data: 10, qos: 1 });
      await testTool.until(() => handled >= 3);
    } finally {
      await close();
    }
  });

  test('[mqtt-t396] a message the server closes on for a few seconds is kept, however many connections that takes, and sent once the server takes it', async () => {
    const warnings: string[] = [];
    vi.spyOn(console, 'warn').mockImplementation((line: string) => {
      warnings.push(line);
    });
    const broker = AedesProvider.create().broker({ port: 0, host: '127.0.0.1' }).attach();
    const { port } = await broker.listen();
    // The publish of the broker fails for a while, as with its Redis away.
    let refused = 0;
    const { mq } = broker.native as unknown as {
      mq: { emit: (packet: { topic: string }, done: (e?: unknown) => void) => unknown };
    };
    const emit = mq.emit.bind(mq);
    vi.spyOn(mq, 'emit').mockImplementation((packet, done) => {
      if (packet.topic === 'jobs/1' && refused < 12) {
        refused++;
        done(new TypeError('away'));
        return mq;
      }
      return emit(packet, done);
    });
    const mqtt = MqttJs.create('flapping')
      .configure({
        url: `mqtt://127.0.0.1:${String(port)}`,
        protocolVersion: 4,
        reconnectPeriodMs: 20,
        callTimeoutMs: 5000,
      })
      .attach();
    try {
      await mqtt.connect();
      await mqtt.publish('jobs/1', { data: 1, qos: 1 });
      assert.equal(refused, 12);
      const told = warnings.filter((l) => l.includes('closes the connection each time'));
      assert.equal(told.length, 1, warnings.join('\n'));
    } finally {
      await mqtt.close();
      await broker.close();
    }
  });
});
