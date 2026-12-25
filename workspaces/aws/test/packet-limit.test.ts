import { once } from 'node:events';
import { createServer, type Socket } from 'node:net';
import { strict as assert } from 'node:assert';
import { afterEach, describe, test } from 'vitest';
import { testTool } from '@leyyo/core/testing';
import { MqttMessageTooLargeError, mqtts } from '@leyyo/mqtt';
import { MqttAws } from '@leyyo/mqtt-aws';

afterEach(() => {
  mqtts.$testReset();
});

/** A server on MQTT 5 that announces `limitBytes` and counts the bytes sent after the CONNECT. */
async function announcing(limitBytes: number): Promise<{
  readonly port: number;
  readonly received: () => number;
  readonly close: () => void;
}> {
  let received = 0;
  const sockets = new Set<Socket>();
  const server = createServer((socket) => {
    sockets.add(socket);
    socket.on('error', () => undefined);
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
    port: address.port,
    received: () => received,
    close: () => {
      sockets.forEach((s) => s.destroy());
      server.close();
    },
  };
}

describe('the packet limit of the server', () => {
  test('[mqtt-t393] the limit the server announces is compared with the whole packet, not the payload', async () => {
    const send = async (limitBytes: number): Promise<number> => {
      const server = await announcing(limitBytes);
      const mqtt = MqttAws.create(`announced-${String(limitBytes)}`)
        .configure({ endpoint: '127.0.0.1', port: server.port, auth: 'none' })
        .native({ disableMetrics: true })
        .attach();
      try {
        await mqtt.connect();
        await mqtt.publish('readings/ölçüm', {
          data: Buffer.alloc(300),
          qos: 0,
          headers: { 'device-kind': 'ölçer' },
        });
        await testTool.settle(100);
        return server.received();
      } finally {
        await mqtt.close();
        server.close();
      }
    };
    const bytes = await send(100_000);
    assert.ok(bytes > 300, String(bytes));
    assert.equal(await send(bytes), bytes);
    await assert.rejects(send(bytes - 1), MqttMessageTooLargeError);
  });
});
