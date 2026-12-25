import { once, type EventEmitter } from 'node:events';
import { connect as connectSocket, createServer, type Server, type Socket } from 'node:net';
import { afterEach, describe, onTestFinished, test, vi } from 'vitest';
import { strict as assert } from 'node:assert';
import { cache } from '@leyyo/cache';
import { CacheMemory } from '@leyyo/cache/testing';
import { CacheIoredis } from '@leyyo/cache-ioredis';
import { Redis } from '@leyyo/cache-ioredis/sdk';
import { logger, provider, ServiceUnavailableError, testResets } from '@leyyo/core';
import { testMatch, testTool } from '@leyyo/core/testing';
import { MqttBrokerHost, MqttUnavailableError } from '@leyyo/mqtt';
import { AedesProvider } from '@leyyo/mqtt-aedes';
import { AedesRedis, type AedesRedisOptions } from '@leyyo/mqtt-aedes-redis';
import { mqttjs } from '@leyyo/mqtt-js/sdk';
import { vitestKit } from '@leyyo/test/vitest';

// The tests with two pods run when CACHE_IOREDIS_URL is set (`ly-redis` of the leyyo catalog:
// `test-containers/README.md` of leyyo/docker-compose); skipped otherwise. Every test has a cache
// prefix of its own, so a shared server is fine; its keys are removed at the end.
const {
  url,
  // The tests of a failover run when CACHE_IOREDIS_SENTINELS is set (`ly-redis-sentinel` of the
  // same catalog, with CACHE_IOREDIS_SENTINEL_URL and CACHE_IOREDIS_SENTINEL_NAME); skipped
  // otherwise. They fail its primary over, so nothing else may use it meanwhile.
  sentinelUrl,
  sentinels,
  sentinelName = 'mymaster',
} = testTool.envOf('CACHE_IOREDIS');

/** A port nothing listens on. */
const NOWHERE = 'redis://127.0.0.1:1';

/** What a pod tells once its three Redis connections are back as one link (`RedisLink`). */
const LINKED = 'the Redis connections of the MQTT broker are all back; it takes messages again';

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

/** What a pod tells of its own work (`clientReady`, `publish`, `clientDisconnect` of Aedes). */
function events(broker: AedesProvider): EventEmitter {
  return broker.native;
}

/**
 * Resolves when a pod finished the connect of the client id: Aedes reads the queue of a session
 * after its CONNACK and tells `clientReady` after that read.
 */
function ready(broker: AedesProvider, clientId: string): Promise<void> {
  return new Promise((resolve) => {
    const listener = (made: { id: string }): void => {
      if (made.id === clientId) {
        events(broker).off('clientReady', listener);
        resolve();
      }
    };
    events(broker).on('clientReady', listener);
  });
}

/**
 * Resolves when a pod finished a publish to the topic: the message is queued for the sessions
 * that are away and handed to Redis. Asked before the publish is sent; the answer to a later packet (Aedes handles the packets of a client side by
 * side) does not say it.
 */
function published(broker: AedesProvider, topic: string): Promise<void> {
  return new Promise((resolve) => {
    const listener = (packet: { topic: string }): void => {
      if (packet.topic === topic) {
        events(broker).off('publish', listener);
        resolve();
      }
    };
    events(broker).on('publish', listener);
  });
}

/**
 * A client whose connect the broker finished: a Redis lost in the middle of the read of its queue
 * would close it, which is not what the tests of an outage look at.
 */
async function settled(broker: AedesProvider, options: mqttjs.IClientOptions): Promise<TestClient> {
  const done = ready(broker, options.clientId ?? '');
  const made = await client(broker, options);
  await done;
  return made;
}

/** Resolves when a client got that many messages; nothing but the test's own time limit ends it. */
function received(of: TestClient, count: number): Promise<void> {
  return new Promise((resolve) => {
    const listener = (): void => {
      if (of.got.length >= count) {
        of.client.off('message', listener);
        resolve();
      }
    };
    of.client.on('message', listener);
    listener();
  });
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

  /** Three connections for each pod. */
  async away(): Promise<void> {
    this._lines.length = 0;
    await this._proxy.drop();
    await this.waitTold(
      'the MQTT broker lost a Redis connection, reconnecting',
      this.pods.length * 3,
    );
  }

  /** Until every pod told that it takes messages again: its three connections are one link. */
  async back(): Promise<void> {
    await this._proxy.serve();
    await this.waitTold(LINKED, this.pods.length);
  }

  /** How often a message was logged since Redis went away. */
  told(message: string): number {
    return this._lines.filter((l) => l.message === message).length;
  }

  /** Until a message was logged that often since Redis went away. */
  async waitTold(message: string, count: number): Promise<void> {
    await vi.waitFor(
      () => {
        assert.equal(this.told(message), count);
      },
      { timeout: 15_000 },
    );
  }
}

/** The connections a broker makes from its cache connection: store, publish and subscribe per pod. */
function duplicatesOf(connection: CacheIoredis): Redis[] {
  const made: Redis[] = [];
  const root = redisOf(connection);
  const duplicate = root.duplicate.bind(root);
  vi.spyOn(root, 'duplicate').mockImplementation((override?: object) => {
    const copy = duplicate(override);
    made.push(copy);
    return copy;
  });
  return made;
}

/** A Redis server or a sentinel of the catalog's Sentinel set. */
interface Address {
  readonly host: string;
  readonly port: number;
}

/**
 * The Sentinel set of the catalog: a primary, a replica and three sentinels, whose primary the
 * tests fail over by an order (`order`), by ending it (`end`) or by freezing it (`freeze`: it
 * keeps its connections and answers nobody, like a machine that hangs).
 */
class Sentinels {
  private readonly _auth = new URL(sentinelUrl ?? NOWHERE);
  readonly addresses: readonly Address[] = (sentinels ?? '').split(',').map((s) => {
    const [host = '', port] = s.split(':');
    return { host, port: Number(port) };
  });

  /** The cache connection `store` of a test, through the sentinels; the set is whole by then. */
  async store(): Promise<CacheIoredis> {
    await this.whole();
    run += 1;
    const connection = CacheIoredis.create('store')
      .configure({
        url: sentinelUrl ?? '',
        prefix: `mqtt-t-${String(process.pid)}-${String(run)}`,
        commandTimeoutMs: COMMAND_TIMEOUT_MS,
      })
      .native({
        sentinels: [...this.addresses],
        name: sentinelName,
        sentinelPassword: this._password,
        // The cache connection does not set it itself: idle, it would stay on a frozen primary.
        failoverDetector: true,
      })
      .attach();
    onTestFinished(async () => {
      if (connection.isConnected) {
        await connection.deleteByPrefix('pods');
      }
      await connection.close();
    });
    await connection.connect();
    return connection;
  }

  /** The primary, as the first sentinel names it. */
  async primary(): Promise<Address> {
    const [first] = this.addresses;
    assert.ok(first !== undefined);
    const [host, port] = (await this._ask(first, [
      'sentinel',
      'get-master-addr-by-name',
      sentinelName,
    ])) as string[];
    return { host: host ?? '', port: Number(port) };
  }

  /** Until all sentinels name one primary, agree, and its replica follows it. */
  async whole(): Promise<void> {
    await vi.waitFor(
      async () => {
        const at = await this.primary();
        for (const sentinel of this.addresses) {
          const told = await this._ask(sentinel, [
            'sentinel',
            'get-master-addr-by-name',
            sentinelName,
          ]);
          testMatch.same(told, [at.host, String(at.port)]);
          const [replica] = (await this._ask(sentinel, [
            'sentinel',
            'replicas',
            sentinelName,
          ])) as string[][];
          assert.equal(replica?.[replica.indexOf('flags') + 1], 'slave');
          assert.match(
            String(await this._ask(sentinel, ['sentinel', 'ckquorum', sentinelName])),
            /^OK/,
          );
        }
        const info = String(await this._ask(at, ['info', 'replication'], true));
        assert.match(info, /^role:master/m);
        assert.match(info, /state=online/);
      },
      { timeout: 30_000, interval: 200 },
    );
  }

  /** What a server says of itself: `master` or `slave`. */
  async roleOf(at: Address): Promise<string | undefined> {
    return /^role:(\w+)/m.exec(String(await this._ask(at, ['info', 'replication'], true)))?.[1];
  }

  /** `SENTINEL FAILOVER`: the old primary stays alive. */
  async order(): Promise<void> {
    const [first] = this.addresses;
    assert.ok(first !== undefined);
    await this._ask(first, ['sentinel', 'failover', sentinelName]);
  }

  /** Ends the process of the primary without a word to its replica; the container starts it again. */
  async end(): Promise<void> {
    const at = await this.primary();
    // The server closes the connection instead of an answer.
    await this._ask(at, ['shutdown', 'nosave', 'now', 'force'], true).catch(() => undefined);
  }

  /** The primary answers no client for 8 seconds, the sentinels included. */
  async freeze(): Promise<void> {
    await this._ask(await this.primary(), ['client', 'pause', '8000', 'all'], true);
  }

  private get _password(): string {
    return decodeURIComponent(this._auth.password);
  }

  /** One command on a connection of its own. */
  private async _ask(
    at: Address,
    [name = '', ...args]: readonly string[],
    isServer = false,
  ): Promise<unknown> {
    const one = new Redis({
      ...at,
      ...(isServer ? { username: decodeURIComponent(this._auth.username) } : {}),
      password: this._password,
      lazyConnect: true,
      enableReadyCheck: false,
      disableClientInfo: true,
      protocol: 2,
      commandTimeout: 1000,
      retryStrategy: () => null,
    });
    one.on('error', () => undefined);
    try {
      await one.connect();
      return await one.call(name, ...args);
    } finally {
      one.disconnect();
    }
  }
}

/** Until the pods told that often that their three connections are one link again. */
async function linked(
  lines: readonly { readonly message: string }[],
  count: number,
): Promise<void> {
  await vi.waitFor(
    () => {
      assert.ok(lines.filter((l) => l.message === LINKED).length >= count);
    },
    { timeout: 30_000 },
  );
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

  test('[mqtt-t367] the health check of a broker clustered on Redis is registered as critical, the one of a broker on one pod stays non-critical', async () => {
    const infra = testTool.infra();
    const plain = AedesProvider.create('single').broker({ port: 0 }).attach();
    onTestFinished(() => plain.close());
    assert.equal(plain.isHealthCritical, false);
    const single = new MqttBrokerHost();
    await single.start();
    assert.equal(infra.checks.get('mqtt-broker-single')?.critical, false);
    await single.stop();
    provider.$testClear('mqtt-broker');
    assert.equal(AedesRedis.create().isCritical, true);
    CacheIoredis.create('store').configure({ url: NOWHERE, prefix: 't' }).attach();
    const broker = AedesProvider.create('pods')
      .cluster(AedesRedis.create({ cache: 'store' }))
      .broker({ port: 0 })
      .attach();
    onTestFinished(() => broker.close());
    assert.equal(broker.isHealthCritical, true);
    const host = new MqttBrokerHost();
    // The Redis is nowhere: the start fails, and the check registered before it is critical.
    await assert.rejects(host.start(), (e: unknown) => e instanceof MqttUnavailableError);
    const check = infra.checks.get('mqtt-broker-pods');
    assert.equal(check?.critical, true);
    await assert.rejects(
      check.check(new AbortController().signal),
      (e: unknown) => e instanceof MqttUnavailableError,
    );
    await host.stop();
  });

  test('[mqtt-t368] a cache connection set up for Redis Sentinel for a replica is refused before a connection opens; sentinels that do not answer fail the start with a 503', async () => {
    const sentinels = [{ host: '127.0.0.1', port: 1 }];
    CacheIoredis.create('replica')
      .configure({ url: NOWHERE, prefix: 't' })
      .native({ sentinels, name: 'mymaster', role: 'slave' })
      .attach();
    const broker = AedesProvider.create('replica')
      .cluster(AedesRedis.create({ cache: 'replica' }))
      .broker({ port: 0 })
      .attach();
    provider.$testClear('mqtt-broker');
    onTestFinished(() => broker.close());
    await assert.rejects(
      broker.listen(),
      testMatch.error({
        code: 'leyyo.mqtt.aedes-redis.sentinel-options',
        params: { option: 'role', cache: 'replica' },
      }),
    );
    assert.equal(broker.address, undefined);
    assert.equal(cache.get('replica').isConnected, false);
    const away = CacheIoredis.create('away')
      .configure({ url: NOWHERE, prefix: 't', commandTimeoutMs: 500 })
      .native({ sentinels, name: 'mymaster', sentinelRetryStrategy: () => null })
      .attach();
    onTestFinished(() => away.close());
    await assert.rejects(
      AedesRedis.create({ cache: 'away' }).open(),
      (e: unknown) => e instanceof MqttUnavailableError,
    );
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
    await Promise.all([received(reader, 3), received(other, 2)]);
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
    await Promise.all([received(other, 3), received(reader, 4)]);
    testMatch.same(texts(other), ['t0', 't1', 't3']);
    testMatch.same(texts(reader), ['t0', 't1', 'd2', 'd4']);
  });

  test('[mqtt-t316] a retained message stored through one pod is given to a new subscriber of the other, until it is cleared', async () => {
    await store();
    const [a, b] = [await pod('a'), await pod('b')];
    const writer = await client(a, { clientId: 'writer' });
    const stored = published(a, 'state/lamp');
    await writer.client.publishAsync('state/lamp', 'on', { qos: 1, retain: true });
    await stored;
    const first = await client(b, { clientId: 'first' });
    await first.client.subscribeAsync('state/#', { qos: 1 });
    await received(first, 1);
    testMatch.same(first.got, [{ topic: 'state/lamp', text: 'on', qos: 1, isRetained: true }]);
    // Cleared through the other pod: an empty retained message.
    const cleared = published(b, 'state/lamp');
    await first.client.publishAsync('state/lamp', '', { qos: 1, retain: true });
    await cleared;
    const second = await client(a, { clientId: 'second' });
    await second.client.subscribeAsync('state/#', { qos: 1 });
    await writer.client.publishAsync('state/door', 'open', { qos: 1 });
    await received(second, 1);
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
    const queued = published(b, 'commands/device-1');
    await writer.client.publishAsync('commands/device-1', 'reboot', { qos: 1 });
    await queued;
    // The queued packet is in Redis, under the prefix of the cache connection and the namespace.
    const prefix = `${connection.prefix}:pods:`;
    const root = redisOf(connection);
    const keys = await root.keys(`${prefix}packet:*`);
    assert.ok(keys.length >= 1);
    const ttls = await Promise.all(keys.map((k) => root.ttl(k)));
    assert.ok(ttls.every((t) => t > 0 && t <= 60));
    const after = await client(b, { clientId: 'device-1', clean: false });
    assert.equal(after.hasSession, true);
    await received(after, 1);
    testMatch.same(
      after.got.map((g) => [g.topic, g.text, g.qos]),
      [['commands/device-1', 'reboot', 1]],
    );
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
    await received(watcher, 1);
    testMatch.same(
      watcher.got.map((g) => [g.topic, g.text]),
      [['gone/device-2', 'lost']],
    );
  });

  test('[mqtt-t319] two brokers on one Redis with namespaces of their own share neither messages nor keys', async () => {
    const connection = await store();
    const [one, two] = [await pod('one'), await pod('two', { namespace: 'other' })];
    const reader = await client(two, { clientId: 'reader' });
    await reader.client.subscribeAsync('#', { qos: 1 });
    const stranger = await client(one, { clientId: 'stranger' });
    const theirs = published(one, 'news');
    await stranger.client.publishAsync('news', 'theirs', { qos: 1, retain: true });
    await theirs;
    const writer = await client(two, { clientId: 'writer' });
    await writer.client.publishAsync('news', 'ours', { qos: 1 });
    await received(reader, 1);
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
    const left = once(events(a), 'clientDisconnect');
    const second = await client(b, { clientId: 'device-3' });
    await Promise.all([closed, left]);
    assert.equal(a.native.connectedClients, 0);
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
    // Each pod takes messages again once its three connections are back as one link.
    await vi.waitFor(
      () => {
        assert.equal(told(LINKED), 2);
      },
      { timeout: 10_000 },
    );
    assert.equal(told('a Redis connection of the MQTT broker is back'), 6);
    assert.equal(told('the MQTT broker lost a Redis connection, reconnecting'), 6);
    await writer.client.publishAsync('line/1', 'again', { qos: 1 });
    await received(reader, 1);
    testMatch.same(texts(reader), ['again']);
    // Away for good: both pods still close.
    await proxy.drop();
    const started = Date.now();
    await Promise.all([a.close(), b.close()]);
    assert.ok(Date.now() - started < 4000);
    assert.equal(a.address, undefined);
  }, 30_000);

  test('[mqtt-t377] a persistent session that subscribes to several filters in one packet gets its SUBACK and all of them; a subscribe whose change is lost on its way through Redis ends when a connection is lost, and the client is closed', async () => {
    const connection = await store();
    const made = duplicatesOf(connection);
    const [a, b] = [await pod('a'), await pod('b')];
    const device = await settled(a, { clientId: 'device-5', clean: false });
    const granted = await device.client.subscribeAsync({
      'one/#': { qos: 1 },
      'two/#': { qos: 2 },
      'three/#': { qos: 0 },
    });
    testMatch.same(
      granted.map((g) => g.qos),
      [1, 2, 0],
    );
    await device.client.unsubscribeAsync(['one/#', 'three/#']);
    const writer = await client(b, { clientId: 'writer' });
    await writer.client.publishAsync('one/1', 'no', { qos: 1 });
    await writer.client.publishAsync('two/1', 'yes', { qos: 2 });
    await received(device, 1);
    testMatch.same(texts(device), ['yes']);
    // Redis takes the change and the pod never gets it back, as when the server dies right then.
    const [, publishing, subscribing] = made;
    assert.ok(publishing !== undefined && subscribing !== undefined);
    const swallowed = new Promise<void>((resolve) => {
      vi.spyOn(publishing, 'publish').mockImplementationOnce(() => {
        resolve();
        return Promise.resolve(1);
      });
    });
    const gone = closed(device);
    const asked = device.client.subscribeAsync('four/#', { qos: 1 }).catch(() => 'closed');
    await swallowed;
    subscribing.disconnect(true);
    await gone;
    device.client.end(true);
    assert.equal(await Promise.race([asked, gone.then(() => 'closed')]), 'closed');
  });

  test('[mqtt-t401] a client that never reads the messages it publishes to itself is read from no more, with a clean and a persistent session; it gets them all once it reads', async () => {
    await store();
    const broker = await pod('unread');
    for (const clean of [true, false]) {
      const own = await settled(broker, { clientId: `own-${String(clean)}`, clean, keepalive: 0 });
      await own.client.subscribeAsync('jobs/#', { qos: 1 });
      let taken = 0;
      const count = (packet: { topic: string }): void => {
        taken += packet.topic === 'jobs/1' ? 1 : 0;
      };
      events(broker).on('publish', count);
      own.client.stream.pause();
      const total = 1500;
      for (let n = 0; n < total; n++) {
        own.client.publish('jobs/1', `${String(n)}:`.padEnd(20_000, '.'), { qos: 1 }, () => {
          // Acknowledged once it reads.
        });
      }
      await testTool.settle(2000);
      assert.ok(taken < total / 4, `clean ${String(clean)}: took ${String(taken)}`);
      own.client.stream.resume();
      await received(own, total);
      testMatch.same(
        own.got.map((g) => Number(g.text.split(':')[0])).toSorted((a, b) => a - b),
        Array.from({ length: total }, (_v, n) => n),
      );
      events(broker).off('publish', count);
      await own.client.endAsync();
    }
  }, 60_000);
});

describe.skipIf(url === undefined)('a clustered broker while Redis is away', () => {
  vitestKit.useRealRun({
    package: '@leyyo/mqtt-aedes-redis',
    target: 'Redis 8 (redis:8)',
    kind: 'container',
  });
  test('[mqtt-t325] while Redis is away a QoS 0 publish is taken and reaches no subscriber, not even on the same pod, a QoS 1 publish gets no PUBACK, and their publishers are closed', async () => {
    const outage = await Outage.open('a');
    const [a] = outage.pods as [AedesProvider];
    const local = await settled(a, { clientId: 'local' });
    await local.client.subscribeAsync('line/#', { qos: 1 });
    const zero = await settled(a, { clientId: 'zero' });
    const one = await settled(a, { clientId: 'one' });
    await outage.away();
    const gone = Promise.all([closed(zero), closed(one)]);
    await zero.client.publishAsync('line/0', 'q0', { qos: 0 });
    const answers: string[] = [];
    one.client.on('packetreceive', (packet) => answers.push(packet.cmd));
    one.client.publish('line/1', 'q1', { qos: 1 });
    await gone;
    testMatch.same(answers, []);
    testMatch.same(texts(local), []);
    // A client that sent nothing stays.
    assert.equal(local.client.connected, true);
    assert.equal(a.native.connectedClients, 1);
  }, 30_000);

  test('[mqtt-t392] every QoS 1 message sent while Redis is away reaches the subscriber once Redis is back, sent again by a client that got no PUBACK', async () => {
    const outage = await Outage.open('a');
    const [a] = outage.pods as [AedesProvider];
    const local = await settled(a, { clientId: 'local' });
    await local.client.subscribeAsync('line/#', { qos: 1 });
    const one = await settled(a, { clientId: 'one', clean: false, reconnectPeriod: 200 });
    await outage.away();
    const gone = closed(one);
    const sent = Array.from({ length: 20 }, (_, index) =>
      one.client.publishAsync('line/1', String(index), { qos: 1 }),
    );
    await gone;
    await outage.back();
    await Promise.all(sent);
    await vi.waitFor(() => {
      assert.equal(new Set(texts(local)).size, 20);
    });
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
    const sent = two.client.publishAsync('line/2', 'q2', { qos: 2 });
    await gone;
    testMatch.same(answers, []);
    await outage.back();
    // MQTT.js connects again, keeps the message of its session and sends it again with its id.
    await sent;
    await received(local, 1);
    testMatch.same(
      local.got.map((g) => [g.topic, g.text, g.qos]),
      [['line/2', 'q2', 2]],
    );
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
    await outage.waitTold(
      'the MQTT broker could not read the retained messages of a subscription',
      1,
    );
    await outage.back();
    const writer = await client(b, { clientId: 'writer' });
    await writer.client.publishAsync('late/1', 'after', { qos: 1 });
    await received(late, 1);
    testMatch.same(texts(late), ['after']);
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
    const queued = published(a, 'commands/device-4');
    await writer.client.publishAsync('commands/device-4', 'reboot', { qos: 1 });
    await queued;
    const after = await client(a, { clientId: 'device-4', clean: false });
    assert.equal(after.hasSession, true);
    await received(after, 1);
    testMatch.same(texts(after), ['reboot']);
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

  test('[mqtt-t369] the critical check a host registered for a clustered broker answers UP while Redis is there, DOWN with the states while it is away and UP again when it is back, and never throws meanwhile', async () => {
    const proxy = await RedisProxy.open();
    await store(proxy.url, COMMAND_TIMEOUT_MS);
    const infra = testTool.infra();
    const broker = AedesProvider.create('ready')
      .cluster(AedesRedis.create({ cache: 'store', namespace: 'pods' }))
      .broker({ port: 0 })
      .attach();
    onTestFinished(() => broker.close());
    const lines = logger.$testCapture();
    const host = new MqttBrokerHost();
    await host.start();
    const check = infra.checks.get('mqtt-broker-ready');
    assert.equal(check?.critical, true);
    const signal = new AbortController().signal;
    const ask = async (): Promise<string> =>
      ((await check.check(signal)) as { status: string }).status;
    assert.equal(await ask(), 'UP');
    await proxy.drop();
    await vi.waitFor(
      () => {
        assert.equal(
          lines.filter((l) => l.message === 'the MQTT broker lost a Redis connection, reconnecting')
            .length,
          3,
        );
      },
      { timeout: 15_000 },
    );
    // Answered, not thrown: the report holds the states, and the broker still listens.
    assert.equal(await ask(), 'DOWN');
    assert.ok(broker.address !== undefined);
    await proxy.serve();
    await vi.waitFor(
      () => {
        assert.equal(lines.filter((l) => l.message === LINKED).length, 1);
      },
      { timeout: 15_000 },
    );
    assert.equal(await ask(), 'UP');
    await host.stop();
  }, 30_000);

  test('[mqtt-t359] while only the subscribing connection of a pod is away the pod takes no QoS 2 publish and its health is DOWN; once it subscribed again the message sent again is delivered once', async () => {
    const connection = await store();
    const made: Redis[] = [];
    const root = redisOf(connection);
    const duplicate = root.duplicate.bind(root);
    vi.spyOn(root, 'duplicate').mockImplementation((override?: object) => {
      const copy = duplicate(override);
      made.push(copy);
      return copy;
    });
    const a = await pod('a');
    const [, , subscribing] = made;
    assert.ok(subscribing !== undefined);
    const lines = logger.$testCapture();
    const local = await settled(a, { clientId: 'local' });
    await local.client.subscribeAsync('line/#', { qos: 2 });
    const two = await settled(a, { clientId: 'two', clean: false, reconnectPeriod: 200 });
    const answers: string[] = [];
    two.client.on('packetreceive', (packet) => answers.push(packet.cmd));
    // The store and the publishing connection stay: without the link the pod would store the
    // message, publish it into a Redis in which it is not subscribed, and acknowledge it.
    const cut = once(subscribing, 'end');
    subscribing.disconnect();
    await cut;
    const down = await a.checkHealth();
    assert.equal(down?.status, 'DOWN');
    testMatch.same(down.details['redis'], { store: 'ready', publish: 'ready', subscribe: 'end' });
    const gone = closed(two);
    const sent = two.client.publishAsync('line/2', 'q2', { qos: 2 });
    await gone;
    testMatch.same(answers, []);
    await subscribing.connect();
    await vi.waitFor(
      () => {
        assert.equal(lines.filter((l) => l.message === LINKED).length, 1);
      },
      { timeout: 15_000 },
    );
    assert.equal((await a.checkHealth())?.status, 'UP');
    // MQTT.js connects again and sends the message of its session again.
    await sent;
    await received(local, 1);
    testMatch.same(
      local.got.map((g) => [g.topic, g.text, g.qos]),
      [['line/2', 'q2', 2]],
    );
  }, 30_000);
});

describe.skipIf(sentinels === undefined || sentinelUrl === undefined)(
  'a clustered broker on Redis Sentinel',
  () => {
    vitestKit.useRealRun({
      package: '@leyyo/mqtt-aedes-redis',
      target: 'Redis 8 with Sentinel (redis:8)',
      kind: 'container',
    });

    test('[mqtt-t375] over a failover ordered by hand every connection of the pods moves to the new primary, and retained messages, sessions, queued QoS 1 and 2 messages, subscriptions and wills are there; a pod whose connections are on two servers takes messages only once they are on one', async () => {
      const set = new Sentinels();
      const connection = await set.store();
      const made = duplicatesOf(connection);
      const [a, b] = [await pod('a'), await pod('b')];
      const reader = await settled(b, { clientId: 'reader' });
      await reader.client.subscribeAsync({ 'line/#': { qos: 2 }, 'gone/#': { qos: 1 } });
      const device = await settled(a, { clientId: 'device-6', clean: false });
      await device.client.subscribeAsync('commands/#', { qos: 2 });
      await device.client.endAsync();
      const mortal = await settled(a, {
        clientId: 'mortal',
        will: { topic: 'gone/mortal', payload: Buffer.from('lost'), qos: 1, retain: false },
      });
      const writer = await settled(b, { clientId: 'writer' });
      for (const [topic, text, qos, retain] of [
        ['state/lamp', 'on', 1, true],
        ['commands/1', 'c1', 1, false],
        ['commands/2', 'c2', 2, false],
      ] as const) {
        const done = published(b, topic);
        await writer.client.publishAsync(topic, text, { qos, retain });
        await done;
      }
      // What the replica has not got yet at a failover is lost; here it has everything.
      assert.equal(await redisOf(connection).wait(1, 5000), 1);
      const old = await set.primary();
      const lines = logger.$testCapture();
      await set.order();
      await linked(lines, 2);
      // The old primary still takes writes; the pods left it when the sentinels told the switch.
      assert.equal(await set.roleOf(old), 'master');
      const now = await set.primary();
      assert.notEqual(now.port, old.port);
      assert.equal(made.length, 6);
      testMatch.same(
        made.map((m) => m.stream.remotePort),
        made.map(() => now.port),
      );
      assert.equal((await a.checkHealth())?.status, 'UP');
      const fresh = await client(a, { clientId: 'fresh' });
      await fresh.client.subscribeAsync('state/#', { qos: 1 });
      await received(fresh, 1);
      testMatch.same(texts(fresh), ['on']);
      const back = await client(b, { clientId: 'device-6', clean: false });
      assert.equal(back.hasSession, true);
      await received(back, 2);
      testMatch.same(texts(back), ['c1', 'c2']);
      const other = await settled(a, { clientId: 'other' });
      await other.client.publishAsync('line/0', 'q0', { qos: 0 });
      await other.client.publishAsync('line/1', 'q1', { qos: 1 });
      await other.client.publishAsync('line/2', 'q2', { qos: 2 });
      await received(reader, 3);
      mortal.client.stream.destroy();
      await received(reader, 4);
      testMatch.same(texts(reader).sort(), ['lost', 'q0', 'q1', 'q2']);
      // The subscribing connection of `a` comes back and answers as another server, once.
      const subscribing = made[2];
      assert.ok(subscribing !== undefined);
      // ioredis asks `INFO` with a callback when it connects, the link asks `INFO server`.
      const info = subscribing.info.bind(subscribing) as (...args: unknown[]) => Promise<string>;
      const elsewhere = vi
        .spyOn(subscribing, 'info')
        .mockImplementation((...args: unknown[]) =>
          args[0] === 'server' ? Promise.resolve('run_id:0ld') : info(...args),
        );
      const closes = made.slice(0, 2).map((m) => once(m, 'close'));
      lines.length = 0;
      subscribing.disconnect(true);
      // All three connect again, and the pod takes nothing meanwhile.
      await Promise.all(closes);
      assert.equal((await a.checkHealth())?.status, 'DOWN');
      assert.equal(lines.filter((l) => l.message === LINKED).length, 0);
      elsewhere.mockRestore();
      await linked(lines, 1);
      assert.equal((await a.checkHealth())?.status, 'UP');
    }, 90_000);

    test.each(['end', 'freeze'] as const)(
      '[mqtt-t376] when the primary is lost (%s) the pod is DOWN and closes who connects, a QoS 2 publish gets no PUBREC and is delivered once after the failover, and the session, its subscription and the retained message are there on the new primary',
      async (loss) => {
        const set = new Sentinels();
        const connection = await set.store();
        const a = await pod('a');
        const local = await settled(a, { clientId: 'local' });
        await local.client.subscribeAsync('line/#', { qos: 2 });
        const device = await settled(a, { clientId: 'device-7', clean: false });
        await device.client.subscribeAsync('commands/#', { qos: 1 });
        await device.client.endAsync();
        const two = await settled(a, { clientId: 'two', clean: false, reconnectPeriod: 200 });
        const stored = published(a, 'state/lamp');
        await two.client.publishAsync('state/lamp', 'on', { qos: 1, retain: true });
        await stored;
        assert.equal(await redisOf(connection).wait(1, 5000), 1);
        const old = await set.primary();
        const answers: string[] = [];
        two.client.on('packetreceive', (packet) => answers.push(packet.cmd));
        const lines = logger.$testCapture();
        assert.equal((await a.checkHealth())?.status, 'UP');
        await set[loss]();
        await vi.waitFor(
          async () => {
            assert.equal((await a.checkHealth())?.status, 'DOWN');
          },
          { timeout: 5000 },
        );
        const gone = closed(two);
        const sent = two.client.publishAsync('line/2', 'q2', { qos: 2 });
        assert.equal(await attempt(a, { clientId: 'fresh' }), 'closed');
        await gone;
        testMatch.same(answers, []);
        await linked(lines, 1);
        assert.notEqual((await set.primary()).port, old.port);
        assert.equal((await a.checkHealth())?.status, 'UP');
        // MQTT.js connects again and sends the message of its session again.
        await sent;
        await received(local, 1);
        testMatch.same(
          local.got.map((g) => [g.topic, g.text, g.qos]),
          [['line/2', 'q2', 2]],
        );
        const queued = published(a, 'commands/1');
        await two.client.publishAsync('commands/1', 'reboot', { qos: 1 });
        await queued;
        const back = await client(a, { clientId: 'device-7', clean: false });
        assert.equal(back.hasSession, true);
        await received(back, 1);
        testMatch.same(texts(back), ['reboot']);
        const late = await client(a, { clientId: 'late' });
        await late.client.subscribeAsync('state/#', { qos: 1 });
        await received(late, 1);
        testMatch.same(texts(late), ['on']);
      },
      90_000,
    );
  },
);
