import { once } from 'node:events';
import { createServer, type Socket } from 'node:net';
import { strict as assert } from 'node:assert';
import { afterEach, describe, test } from 'vitest';
import { connections } from '@leyyo/core';
import { testMatch, testTool } from '@leyyo/core/testing';
import { mqtts } from '@leyyo/mqtt';
import { MqttAws } from '@leyyo/mqtt-aws';

afterEach(() => {
  connections.$testReset();
  mqtts.$testReset();
});

/** A server on MQTT 5 that takes every connection and subscription and keeps no session. */
class ForgetfulServer {
  /** The SUBSCRIBE packets of each start. */
  readonly subscribed: number[] = [];
  private readonly _sockets = new Set<Socket>();
  private readonly _server = createServer((socket) => {
    this._sockets.add(socket);
    socket.on('error', () => undefined);
    socket.on('data', (data: Buffer) => {
      this._answer(socket, data);
    });
  });

  async start(port = 0): Promise<number> {
    this.subscribed.push(0);
    this._server.listen(port, '127.0.0.1');
    await once(this._server, 'listening');
    const address = this._server.address();
    assert.ok(address !== null && typeof address !== 'string');
    return address.port;
  }

  async stop(): Promise<void> {
    const closed = once(this._server, 'close');
    this._server.close();
    this._sockets.forEach((s) => s.destroy());
    this._sockets.clear();
    await closed;
  }

  /** Each packet of the tests is shorter than 128 bytes: its length is one byte. */
  private _answer(socket: Socket, data: Buffer): void {
    for (let at = 0; at + 1 < data.length; at += 2 + (data[at + 1] ?? 0)) {
      const type = (data[at] ?? 0) >> 4;
      if (type === 1) {
        socket.write(Buffer.from([0x20, 0x03, 0x00, 0x00, 0x00]));
      } else if (type === 8) {
        this.subscribed.push((this.subscribed.pop() ?? 0) + 1);
        socket.write(Buffer.from([0x90, 0x04, data[at + 2] ?? 0, data[at + 3] ?? 0, 0x00, 0x00]));
      } else if (type === 12) {
        socket.write(Buffer.from([0xd0, 0x00]));
      }
    }
  }
}

describe('a connection that comes back after a failed try', () => {
  test('[mqtt-t395] its running subscribers are subscribed again, also when a call met the outage; a new start subscribes once', async () => {
    const server = new ForgetfulServer();
    const port = await server.start();
    const mqtt = MqttAws.create('back')
      .configure({ endpoint: '127.0.0.1', port, auth: 'none' })
      .native({ disableMetrics: true })
      .attach();
    const subscribe = (): Promise<unknown> =>
      mqtt.subscribe({ filters: 'readings/+', handler: () => Promise.resolve() });
    try {
      await mqtt.connect();
      await subscribe();
      await server.stop();
      await testTool.until(() => !mqtt.isConnected || undefined, { timeoutMs: 5000 });
      // What a readiness probe does during an outage: the old client is given up, the new one fails.
      await assert.rejects(mqtt.connect());
      await server.start(port);
      await mqtt.connect();
      await testTool.settle(100);
      testMatch.same(server.subscribed, [1, 1]);
      await mqtt.close();
      server.subscribed.push(0);
      await mqtt.connect();
      await subscribe();
      testMatch.same(server.subscribed, [1, 1, 1]);
    } finally {
      await mqtt.close();
      await server.stop();
    }
  }, 30_000);
});
