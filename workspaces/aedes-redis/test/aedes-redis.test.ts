import { once } from 'node:events';
import { connect as connectSocket, createServer, type Server, type Socket } from 'node:net';
import { afterEach, describe, onTestFinished, test, vi } from 'vitest';
import { strict as assert } from 'node:assert';
import { cache } from '@leyyo/cache';
import { CacheMemory } from '@leyyo/cache/testing';
import { CacheIoredis } from '@leyyo/cache-ioredis';
import type { Redis } from '@leyyo/cache-ioredis/sdk';
import { logger, provider, ServiceUnavailableError, testResets } from '@leyyo/core';
import { testMatch, testTool } from '@leyyo/core/testing';
import { MqttUnavailableError } from '@leyyo/mqtt';
import { AedesProvider } from '@leyyo/mqtt-aedes';
import { AedesRedis, type AedesRedisOptions } from '@leyyo/mqtt-aedes-redis';
import { mqttjs } from '@leyyo/mqtt-js/sdk';

// The tests with two pods run when CACHE_IOREDIS_URL is set (`ly-redis` of the leyyo catalog:
// `test-containers/README.md` of leyyo/docker-compose); skipped otherwise. Every test has a cache
// prefix of its own, so a shared server is fine; its keys are removed at the end.
const url = testTool.envOf('CACHE_IOREDIS')['url'];

/** A port nothing listens on. */
const NOWHERE = 'redis://127.0.0.1:1';

let run = 0;

/** A message a test client got. */
interface Got {
  readonly topic: string;
  readonly text: string;
  readonly qos: number;
  readonly isRetained: boolean;
}

/** An MQTT 3.1.1 client of a pod, with what it received. */
interface TestClient {
  readonly client: mqttjs.MqttClient;
  readonly got: Got[];
  /** Whether the broker had a session for the client id. */
  readonly hasSession: boolean;
}

/** The cache connection `store` of a test, on the Redis of the catalog (or `to`), under its own prefix. */
async function store(to: string | undefined = url): Promise<CacheIoredis> {
  run += 1;
  const connection = CacheIoredis.create('store')
    .configure({ url: to ?? '', prefix: `mqtt-t-${String(process.pid)}-${String(run)}` })
    .attach();
  onTestFinished(async () => {
    if (connection.isConnected) {
      await connection.deleteByPrefix('pods');
      await connection.deleteByPrefix('other');
    }
    await connection.close();
  });
  await connection.connect();
  return connection;
}

/** A pod of the broker `pods` on the cache connection `store`, listening on a free port. */
async function pod(name: string, options: AedesRedisOptions = {}): Promise<AedesProvider> {
  const broker = AedesProvider.create(name)
    .cluster(AedesRedis.create({ cache: 'store', namespace: 'pods', ...options }))
    .broker({ port: 0 })
    .attach();
  // A process has one broker; the tests run two pods in one process, so the pool forgets each.
  provider.$testClear('mqtt-broker');
  onTestFinished(() => broker.close());
  await broker.listen();
  return broker;
}

/** Connects a client to a pod and collects its messages. */
async function client(
  broker: AedesProvider,
  options: mqttjs.IClientOptions = {},
): Promise<TestClient> {
  const got: Got[] = [];
  const native = mqttjs.connect(`mqtt://127.0.0.1:${String(broker.address?.port)}`, {
    protocolVersion: 4,
    reconnectPeriod: 0,
    ...options,
  });
  onTestFinished(() => native.endAsync(true));
  native.on('message', (topic, payload, packet) => {
    got.push({ topic, text: payload.toString(), qos: packet.qos, isRetained: packet.retain });
  });
  const connack = await new Promise<mqttjs.IConnackPacket>((resolve, reject) => {
    native.once('connect', resolve);
    native.once('error', reject);
  });
  return { client: native, got, hasSession: connack.sessionPresent };
}

/** The ioredis client of a cache connection of one server. */
function redisOf(connection: CacheIoredis): Redis {
  return connection.native as Redis;
}

/** The texts a client got, in order. */
function texts(of: TestClient): string[] {
  return of.got.map((g) => g.text);
}

afterEach(async () => {
  await testResets.$testRun();
});

describe('the options and the connection of a clustered broker', () => {
  test('[mqtt-t312] a wrong namespace, packetTtlSeconds or maxSessionDelivery, a cache connection that is not ioredis, a Redis Cluster and a proxy are developer errors', async () => {
    const invalid = testMatch.error({ code: 'leyyo.mqtt.aedes-redis.invalid-options' });
    assert.throws(() => AedesRedis.create({ namespace: 'a:b' }), invalid);
    assert.throws(() => AedesRedis.create({ namespace: '' }), invalid);
    assert.throws(() => AedesRedis.create({ packetTtlSeconds: 0 }), invalid);
    assert.throws(() => AedesRedis.create({ packetTtlSeconds: 1.5 }), invalid);
    assert.throws(() => AedesRedis.create({ maxSessionDelivery: -1 }), invalid);
    assert.doesNotThrow(() =>
      AedesRedis.create({ namespace: 'mqtt-2', packetTtlSeconds: 60, maxSessionDelivery: 10 }),
    );
    // No cache connection of the name: the pool's own error.
    await assert.rejects(
      AedesRedis.create().open(),
      testMatch.error({ code: 'leyyo.cache.not-found' }),
    );
    CacheMemory.create('memory').configure({ prefix: 't' }).attach();
    await assert.rejects(
      AedesRedis.create({ cache: 'memory' }).open(),
      testMatch.error({ code: 'leyyo.mqtt.aedes-redis.not-ioredis' }),
    );
    CacheIoredis.create('shards').configure({ url: NOWHERE, prefix: 't' }).cluster().attach();
    CacheIoredis.create('twem').configure({ url: NOWHERE, prefix: 't' }).proxy().attach();
    const topology = testMatch.error({ code: 'leyyo.mqtt.aedes-redis.topology' });
    await assert.rejects(AedesRedis.create({ cache: 'shards' }).open(), topology);
    await assert.rejects(AedesRedis.create({ cache: 'twem' }).open(), topology);
    assert.equal(cache.get('shards').isConnected, false);
  });

  test('[mqtt-t314] a Redis that cannot be reached fails the start of the broker with a 503 and leaves no listening port', async () => {
    const connection = CacheIoredis.create('store')
      .configure({ url: NOWHERE, prefix: 't', commandTimeoutMs: 500 })
      .attach();
    onTestFinished(() => connection.close());
    const broker = AedesProvider.create()
      .cluster(AedesRedis.create({ cache: 'store' }))
      .broker({ port: 0 })
      .attach();
    onTestFinished(() => broker.close());
    await assert.rejects(
      broker.listen(),
      (e: unknown) => e instanceof MqttUnavailableError && e instanceof ServiceUnavailableError,
    );
    assert.equal(broker.address, undefined);
    assert.throws(() => broker.native, testMatch.error({ code: 'leyyo.mqtt.aedes.not-started' }));
  });
});

describe.skipIf(url === undefined)('two pods of a broker on one Redis', () => {
  test("[mqtt-t313] when the broker's own connections cannot open, the start fails with MqttUnavailableError and they are released", async () => {
    const connection = await store();
    const made: Redis[] = [];
    const root = redisOf(connection);
    const duplicate = root.duplicate.bind(root);
    vi.spyOn(root, 'duplicate').mockImplementation((override?: object) => {
      const copy = duplicate({
        ...override,
        host: '127.0.0.1',
        port: 1,
        retryStrategy: () => null,
      });
      made.push(copy);
      return copy;
    });
    const broker = AedesProvider.create()
      .cluster(AedesRedis.create({ cache: 'store' }))
      .broker({ port: 0 })
      .attach();
    onTestFinished(() => broker.close());
    await assert.rejects(broker.listen(), (e: unknown) => e instanceof MqttUnavailableError);
    assert.equal(broker.address, undefined);
    assert.equal(made.length, 3);
    testMatch.same(
      made.map((m) => m.status),
      ['end', 'end', 'end'],
    );
    // The cache connection itself is untouched.
    assert.equal(connection.isConnected, true);
  });

  test('[mqtt-t315] a publish on one pod reaches the subscribers of the other with QoS 0, 1 and 2, once each, and an unsubscribed filter stops for that client only', async () => {
    await store();
    const [a, b] = [await pod('a'), await pod('b')];
    assert.notEqual(a.native.id, b.native.id);
    const reader = await client(b, { clientId: 'reader' });
    const other = await client(b, { clientId: 'other' });
    await reader.client.subscribeAsync({ 'room/+/temp': { qos: 1 }, 'room/a/door': { qos: 2 } });
    await other.client.subscribeAsync('room/+/temp', { qos: 0 });
    const writer = await client(a, { clientId: 'writer' });
    await writer.client.publishAsync('room/a/temp', 't0', { qos: 0 });
    await writer.client.publishAsync('room/b/temp', 't1', { qos: 1 });
    await writer.client.publishAsync('room/a/door', 'd2', { qos: 2 });
    await vi.waitFor(() => {
      assert.equal(reader.got.length, 3);
      assert.equal(other.got.length, 2);
    });
    testMatch.same(
      reader.got.map((g) => [g.topic, g.text, g.qos]),
      [
        ['room/a/temp', 't0', 0],
        ['room/b/temp', 't1', 1],
        ['room/a/door', 'd2', 2],
      ],
    );
    // The same filter stays subscribed for the other client of the pod.
    await reader.client.unsubscribeAsync('room/+/temp');
    await writer.client.publishAsync('room/a/temp', 't3', { qos: 1 });
    await writer.client.publishAsync('room/a/door', 'd4', { qos: 2 });
    await vi.waitFor(() => {
      testMatch.same(texts(other), ['t0', 't1', 't3']);
      testMatch.same(texts(reader), ['t0', 't1', 'd2', 'd4']);
    });
  });

  test('[mqtt-t316] a retained message stored through one pod is given to a new subscriber of the other, until it is cleared', async () => {
    await store();
    const [a, b] = [await pod('a'), await pod('b')];
    const writer = await client(a, { clientId: 'writer' });
    await writer.client.publishAsync('state/lamp', 'on', { qos: 1, retain: true });
    const first = await client(b, { clientId: 'first' });
    await first.client.subscribeAsync('state/#', { qos: 1 });
    await vi.waitFor(() => {
      testMatch.same(first.got, [{ topic: 'state/lamp', text: 'on', qos: 1, isRetained: true }]);
    });
    // Cleared through the other pod: an empty retained message.
    await first.client.publishAsync('state/lamp', '', { qos: 1, retain: true });
    const second = await client(a, { clientId: 'second' });
    await second.client.subscribeAsync('state/#', { qos: 1 });
    await writer.client.publishAsync('state/door', 'open', { qos: 1 });
    await vi.waitFor(() => {
      assert.ok(texts(second).includes('open'));
    });
    testMatch.same(texts(second), ['open']);
  });

  test('[mqtt-t317] a persistent session moves between the pods: a message queued while the client was away is given on the other pod, and lives for packetTtlSeconds', async () => {
    const connection = await store();
    const [a, b] = [
      await pod('a', { packetTtlSeconds: 60 }),
      await pod('b', { packetTtlSeconds: 60 }),
    ];
    const before = await client(a, { clientId: 'device-1', clean: false });
    assert.equal(before.hasSession, false);
    await before.client.subscribeAsync('commands/device-1', { qos: 1 });
    await before.client.endAsync();
    const writer = await client(b, { clientId: 'writer' });
    await writer.client.publishAsync('commands/device-1', 'reboot', { qos: 1 });
    // The queued packet is in Redis, under the prefix of the cache connection and the namespace.
    const prefix = `${connection.prefix}:pods:`;
    const root = redisOf(connection);
    const keys = await root.keys(`${prefix}packet:*`);
    assert.ok(keys.length >= 1);
    await vi.waitFor(async () => {
      const ttls = await Promise.all(keys.map((k) => root.ttl(k)));
      assert.ok(ttls.every((t) => t > 0 && t <= 60));
    });
    const after = await client(b, { clientId: 'device-1', clean: false });
    assert.equal(after.hasSession, true);
    await vi.waitFor(() => {
      testMatch.same(
        after.got.map((g) => [g.topic, g.text, g.qos]),
        [['commands/device-1', 'reboot', 1]],
      );
    });
  });

  test('[mqtt-t318] the will of a client that drops off one pod reaches a subscriber of the other', async () => {
    await store();
    const [a, b] = [await pod('a'), await pod('b')];
    const watcher = await client(b, { clientId: 'watcher' });
    await watcher.client.subscribeAsync('gone/#', { qos: 1 });
    const device = await client(a, {
      clientId: 'device-2',
      will: { topic: 'gone/device-2', payload: Buffer.from('lost'), qos: 1, retain: false },
    });
    device.client.stream.destroy();
    await vi.waitFor(() => {
      testMatch.same(
        watcher.got.map((g) => [g.topic, g.text]),
        [['gone/device-2', 'lost']],
      );
    });
  });

  test('[mqtt-t319] two brokers on one Redis with namespaces of their own share neither messages nor keys', async () => {
    const connection = await store();
    const [one, two] = [await pod('one'), await pod('two', { namespace: 'other' })];
    const reader = await client(two, { clientId: 'reader' });
    await reader.client.subscribeAsync('#', { qos: 1 });
    const stranger = await client(one, { clientId: 'stranger' });
    await stranger.client.publishAsync('news', 'theirs', { qos: 1, retain: true });
    const writer = await client(two, { clientId: 'writer' });
    await writer.client.publishAsync('news', 'ours', { qos: 1 });
    await vi.waitFor(() => {
      assert.ok(texts(reader).includes('ours'));
    });
    testMatch.same(texts(reader), ['ours']);
    const root = redisOf(connection);
    assert.equal(await root.hexists(`${connection.prefix}:pods:retained`, 'news'), 1);
    assert.equal(await root.exists(`${connection.prefix}:other:retained`), 0);
  });

  test('[mqtt-t320] a client id that connects to a second pod is closed on the first', async () => {
    await store();
    const [a, b] = [await pod('a'), await pod('b')];
    const first = await client(a, { clientId: 'device-3' });
    const closed = new Promise<void>((resolve) => {
      first.client.once('close', resolve);
    });
    const second = await client(b, { clientId: 'device-3' });
    await closed;
    await vi.waitFor(() => {
      assert.equal(a.native.connectedClients, 0);
    });
    assert.equal(b.native.connectedClients, 1);
    assert.equal(second.client.connected, true);
  });

  test('[mqtt-t321] a lost Redis is told once per connection, its return too, and messages cross the pods again; a close while it is away does not hang', async () => {
    const target = new URL(url ?? NOWHERE);
    const sockets = new Set<Socket>();
    const serve = (port: number): Promise<Server> =>
      new Promise((resolve) => {
        const server = createServer((socket) => {
          const up = connectSocket(Number(target.port), target.hostname);
          [socket, up].forEach((s) => {
            sockets.add(s);
            s.on('error', () => undefined);
            s.once('close', () => sockets.delete(s));
          });
          socket.pipe(up).pipe(socket);
        });
        server.listen(port, '127.0.0.1', () => {
          resolve(server);
        });
      });
    const drop = async (server: Server): Promise<void> => {
      const closed = once(server, 'close');
      server.close();
      sockets.forEach((s) => s.destroy());
      await closed;
    };
    let proxy = await serve(0);
    onTestFinished(() => drop(proxy));
    const { port } = proxy.address() as { port: number };
    const through = new URL(target.href);
    through.hostname = '127.0.0.1';
    through.port = String(port);
    await store(through.href);
    const [a, b] = [await pod('a'), await pod('b')];
    const reader = await client(b, { clientId: 'reader' });
    await reader.client.subscribeAsync('line/#', { qos: 1 });
    const writer = await client(a, { clientId: 'writer' });
    const lines = logger.$testCapture();
    const told = (message: string): number => lines.filter((l) => l.message === message).length;
    await drop(proxy);
    // Three connections for each of the two pods.
    await vi.waitFor(
      () => {
        assert.equal(told('the MQTT broker lost a Redis connection, reconnecting'), 6);
      },
      { timeout: 5000 },
    );
    proxy = await serve(port);
    await vi.waitFor(
      () => {
        assert.equal(told('a Redis connection of the MQTT broker is back'), 6);
      },
      { timeout: 10_000 },
    );
    assert.equal(told('the MQTT broker lost a Redis connection, reconnecting'), 6);
    await writer.client.publishAsync('line/1', 'again', { qos: 1 });
    await vi.waitFor(() => {
      testMatch.same(texts(reader), ['again']);
    });
    // Away for good: both pods still close.
    await drop(proxy);
    const started = Date.now();
    await Promise.all([a.close(), b.close()]);
    assert.ok(Date.now() - started < 4000);
    assert.equal(a.address, undefined);
  }, 30_000);
});
