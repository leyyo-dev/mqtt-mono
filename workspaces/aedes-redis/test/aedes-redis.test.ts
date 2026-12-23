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
import { vitestKit } from '@leyyo/test/vitest';

// The tests with two pods run when CACHE_IOREDIS_URL is set (`ly-redis` of the leyyo catalog:
// `test-containers/README.md` of leyyo/docker-compose); skipped otherwise. Every test has a cache
// prefix of its own, so a shared server is fine; its keys are removed at the end.
const url = testTool.envOf('CACHE_IOREDIS')['url'];

/** A port nothing listens on. */
const NOWHERE = 'redis://127.0.0.1:1';

/** The command timeout of the cache connection in the tests of a Redis that is away. */
const COMMAND_TIMEOUT_MS = 500;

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
async function store(
  to: string | undefined = url,
  commandTimeoutMs?: number,
): Promise<CacheIoredis> {
  run += 1;
  const connection = CacheIoredis.create('store')
    .configure({
      url: to ?? '',
      prefix: `mqtt-t-${String(process.pid)}-${String(run)}`,
      ...(commandTimeoutMs === undefined ? {} : { commandTimeoutMs }),
    })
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

/**
 * A TCP proxy in front of the Redis of the catalog: `drop()` cuts every connection and stops
 * listening (Redis is away), `serve()` listens again on the same port (it is back).
 */
class RedisProxy {
  private readonly _target = new URL(url ?? NOWHERE);
  private readonly _sockets = new Set<Socket>();
  private _server: Server | undefined;
  private _port = 0;

  /** A listening proxy, dropped when the test ends. */
  static async open(): Promise<RedisProxy> {
    const proxy = new RedisProxy();
    await proxy.serve();
    onTestFinished(() => proxy.drop());
    return proxy;
  }

  /** The URL of the Redis through the proxy. */
  get url(): string {
    const through = new URL(this._target.href);
    through.hostname = '127.0.0.1';
    through.port = String(this._port);
    return through.href;
  }

  async serve(): Promise<void> {
    const server = createServer((socket) => {
      const up = connectSocket(Number(this._target.port), this._target.hostname);
      [socket, up].forEach((s) => {
        this._sockets.add(s);
        s.on('error', () => undefined);
        s.once('close', () => this._sockets.delete(s));
      });
      socket.pipe(up).pipe(socket);
    });
    await new Promise<void>((resolve) => {
      server.listen(this._port, '127.0.0.1', resolve);
    });
    this._port = (server.address() as { port: number }).port;
    this._server = server;
  }

  /**
   * Cuts Redis off, once what the pods had on their way was answered: a command in flight at the
   * cut fails, and with it the client it was for, which is not what these tests look at.
   */
  async drop(): Promise<void> {
    const server = this._server;
    this._server = undefined;
    if (server === undefined) {
      return;
    }
    await new Promise((resolve) => setTimeout(resolve, 100));
    const closed = once(server, 'close');
    server.close();
    this._sockets.forEach((s) => s.destroy());
    await closed;
  }
}

/** The ioredis client of a cache connection of one server. */
function redisOf(connection: CacheIoredis): Redis {
  return connection.native as Redis;
}

/** What a client that tries to connect ends with: its CONNACK, or its connection closed without one. */
function attempt(
  broker: AedesProvider,
  options: mqttjs.IClientOptions,
): Promise<'connected' | 'closed'> {
  const native = mqttjs.connect(`mqtt://127.0.0.1:${String(broker.address?.port)}`, {
    protocolVersion: 4,
    reconnectPeriod: 0,
    ...options,
  });
  onTestFinished(() => native.endAsync(true));
  native.on('error', () => undefined);
  return new Promise((resolve) => {
    native.once('connect', () => {
      resolve('connected');
    });
    native.once('close', () => {
      resolve('closed');
    });
  });
}

/**
 * A client whose connect the broker finished: Aedes reads the queue of a session after its
 * CONNACK, and a Redis lost in the middle of that read closes the client. The answer to a second
 * packet (an UNSUBSCRIBE of a filter nobody has) comes after it.
 */
async function settled(broker: AedesProvider, options: mqttjs.IClientOptions): Promise<TestClient> {
  const made = await client(broker, options);
  await made.client.unsubscribeAsync('settled/none');
  return made;
}

/** Resolves when the connection of a client closed. */
function closed(of: TestClient): Promise<void> {
  return new Promise((resolve) => {
    of.client.once('close', resolve);
  });
}

/**
 * The pods of a broker behind a proxy to Redis, with a command timeout of half a second, and the
 * waits for what the pods tell: `away()` drops the proxy and waits until every connection of the
 * pods told its loss, `back()` serves again and waits until every one told its return.
 */
class Outage {
  private readonly _lines = logger.$testCapture();

  private constructor(
    private readonly _proxy: RedisProxy,
    readonly pods: readonly AedesProvider[],
  ) {}

  static async open(...names: string[]): Promise<Outage> {
    const proxy = await RedisProxy.open();
    await store(proxy.url, COMMAND_TIMEOUT_MS);
    const pods: AedesProvider[] = [];
    for (const name of names) {
      pods.push(await pod(name));
    }
    return new Outage(proxy, pods);
  }

  async away(): Promise<void> {
    this._lines.length = 0;
    await this._proxy.drop();
    await this._told('the MQTT broker lost a Redis connection, reconnecting');
  }

  async back(): Promise<void> {
    await this._proxy.serve();
    await this._told('a Redis connection of the MQTT broker is back');
  }

  /** How often a message was logged since Redis went away. */
  told(message: string): number {
    return this._lines.filter((l) => l.message === message).length;
  }

  /** Three connections for each pod. */
  private async _told(message: string): Promise<void> {
    await vi.waitFor(
      () => {
        assert.equal(this.told(message), this.pods.length * 3);
      },
      { timeout: 15_000 },
    );
  }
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
  vitestKit.useRealRun({
    package: '@leyyo/mqtt-aedes-redis',
    target: 'Redis 8 (redis:8)',
    kind: 'container',
  });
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
    const proxy = await RedisProxy.open();
    await store(proxy.url);
    const [a, b] = [await pod('a'), await pod('b')];
    const reader = await settled(b, { clientId: 'reader' });
    await reader.client.subscribeAsync('line/#', { qos: 1 });
    const writer = await settled(a, { clientId: 'writer' });
    const lines = logger.$testCapture();
    const told = (message: string): number => lines.filter((l) => l.message === message).length;
    await proxy.drop();
    // Three connections for each of the two pods.
    await vi.waitFor(
      () => {
        assert.equal(told('the MQTT broker lost a Redis connection, reconnecting'), 6);
      },
      { timeout: 5000 },
    );
    await proxy.serve();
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
    await proxy.drop();
    const started = Date.now();
    await Promise.all([a.close(), b.close()]);
    assert.ok(Date.now() - started < 4000);
    assert.equal(a.address, undefined);
  }, 30_000);
});

describe.skipIf(url === undefined)('a clustered broker while Redis is away', () => {
  vitestKit.useRealRun({
    package: '@leyyo/mqtt-aedes-redis',
    target: 'Redis 8 (redis:8)',
    kind: 'container',
  });
  test('[mqtt-t325] while Redis is away a QoS 0 publish is taken and a QoS 1 publish is acknowledged, neither reaches a subscriber, not even on the same pod, and the publisher is closed', async () => {
    const outage = await Outage.open('a');
    const [a] = outage.pods as [AedesProvider];
    const local = await settled(a, { clientId: 'local' });
    await local.client.subscribeAsync('line/#', { qos: 1 });
    const zero = await settled(a, { clientId: 'zero' });
    const one = await settled(a, { clientId: 'one' });
    await outage.away();
    const gone = Promise.all([closed(zero), closed(one)]);
    await zero.client.publishAsync('line/0', 'q0', { qos: 0 });
    // Aedes answers PUBACK before it publishes: the acknowledgement says nothing here.
    const acknowledged = await one.client.publishAsync('line/1', 'q1', { qos: 1 });
    assert.equal(acknowledged?.cmd, 'publish');
    assert.equal(one.client.connected, true);
    await gone;
    testMatch.same(texts(local), []);
    // A client that sent nothing stays.
    assert.equal(local.client.connected, true);
    assert.equal(a.native.connectedClients, 1);
  }, 30_000);

  test('[mqtt-t326] while Redis is away a QoS 2 publish gets no PUBREC and its publisher is closed; sent again in its session once Redis is back, it is delivered once', async () => {
    const outage = await Outage.open('a');
    const [a] = outage.pods as [AedesProvider];
    const local = await settled(a, { clientId: 'local' });
    await local.client.subscribeAsync('line/#', { qos: 2 });
    const two = await settled(a, { clientId: 'two', clean: false, reconnectPeriod: 200 });
    const answers: string[] = [];
    two.client.on('packetreceive', (packet) => answers.push(packet.cmd));
    await outage.away();
    const gone = closed(two);
    const published = two.client.publishAsync('line/2', 'q2', { qos: 2 });
    await gone;
    testMatch.same(answers, []);
    await outage.back();
    // MQTT.js connects again, keeps the message of its session and sends it again with its id.
    await published;
    await vi.waitFor(() => {
      testMatch.same(
        local.got.map((g) => [g.topic, g.text, g.qos]),
        [['line/2', 'q2', 2]],
      );
    });
    assert.ok(answers.includes('pubrec'));
  }, 30_000);

  test('[mqtt-t327] a subscribe while Redis is away is answered at the command timeout without its retained messages, the client stays, and the subscription takes messages of the other pod once Redis is back', async () => {
    const outage = await Outage.open('a', 'b');
    const [a, b] = outage.pods as [AedesProvider, AedesProvider];
    const late = await settled(a, { clientId: 'late' });
    await outage.away();
    const started = Date.now();
    const granted = await late.client.subscribeAsync('late/#', { qos: 1 });
    assert.ok(Date.now() - started >= COMMAND_TIMEOUT_MS - 50);
    testMatch.same(
      granted.map((g) => [g.topic, g.qos]),
      [['late/#', 1]],
    );
    assert.equal(late.client.connected, true);
    // The read of the retained messages failed; Aedes had sent the SUBACK by then.
    await vi.waitFor(() => {
      assert.equal(
        outage.told('the MQTT broker could not read the retained messages of a subscription'),
        1,
      );
    });
    await outage.back();
    const writer = await client(b, { clientId: 'writer' });
    await writer.client.publishAsync('late/1', 'after', { qos: 1 });
    await vi.waitFor(() => {
      testMatch.same(texts(late), ['after']);
    });
  }, 30_000);

  test('[mqtt-t328] a connect while Redis is away is closed without a CONNACK, with a clean and with a persistent session; once Redis is back the session is there with its subscription', async () => {
    const outage = await Outage.open('a');
    const [a] = outage.pods as [AedesProvider];
    const before = await client(a, { clientId: 'device-4', clean: false });
    await before.client.subscribeAsync('commands/device-4', { qos: 1 });
    await before.client.endAsync();
    await outage.away();
    assert.equal(await attempt(a, { clientId: 'fresh' }), 'closed');
    assert.equal(await attempt(a, { clientId: 'device-4', clean: false }), 'closed');
    assert.equal(a.native.connectedClients, 0);
    await outage.back();
    const writer = await client(a, { clientId: 'writer' });
    await writer.client.publishAsync('commands/device-4', 'reboot', { qos: 1 });
    // Aedes answers PUBACK first; the answer to a second packet says the publish is done.
    await writer.client.unsubscribeAsync('settled/none');
    const after = await client(a, { clientId: 'device-4', clean: false });
    assert.equal(after.hasSession, true);
    await vi.waitFor(() => {
      testMatch.same(texts(after), ['reboot']);
    });
  }, 30_000);

  test('[mqtt-t329] the health check of a clustered broker is UP while its three Redis connections answer, DOWN with their states while Redis is away, UP again when it is back, and fails once the broker closed', async () => {
    const outage = await Outage.open('a');
    const [a] = outage.pods as [AedesProvider];
    const ready = { store: 'ready', publish: 'ready', subscribe: 'ready' };
    testMatch.same(await a.checkHealth(), {
      status: 'UP',
      details: { cache: 'store', redis: ready },
    });
    // A subscribing connection answers the ping too.
    const reader = await settled(a, { clientId: 'reader' });
    await reader.client.subscribeAsync('line/#', { qos: 1 });
    assert.equal((await a.checkHealth())?.status, 'UP');
    await outage.away();
    const down = await a.checkHealth();
    assert.equal(down?.status, 'DOWN');
    const states = Object.entries(down.details['redis'] as Record<string, string>);
    testMatch.same(
      states.map(([role]) => role),
      ['store', 'publish', 'subscribe'],
    );
    assert.ok(states.every(([, state]) => state !== 'ready'));
    await outage.back();
    testMatch.same((await a.checkHealth())?.details['redis'], ready);
    await a.close();
    await assert.rejects(a.checkHealth(), (e: unknown) => e instanceof MqttUnavailableError);
  }, 30_000);
});
