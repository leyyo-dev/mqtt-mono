import { cache } from '@leyyo/cache';
import { CacheIoredis } from '@leyyo/cache-ioredis';
import type { Redis, RedisOptions } from '@leyyo/cache-ioredis/sdk';
import { BaseError, DeveloperError, logger } from '@leyyo/core';
import { type MqttBrokerHealth, MqttUnavailableError } from '@leyyo/mqtt';
import type { AedesCluster, AedesClusterParts } from '@leyyo/mqtt-aedes';
import { ChannelPrefix } from './channel-prefix.ts';
import { RedisLink } from './redis-link.ts';
import { SubscriptionGuard } from './subscription-guard.ts';

/** The options of `AedesRedis.create(...)`. */
export interface AedesRedisOptions {
  /** The name of the attached `CacheIoredis` connection whose Redis is used; `main` by default. */
  readonly cache?: string;
  /**
   * What the keys and channels of the broker are under, after the prefix of the cache connection:
   * `<cache prefix>:<namespace>:...`; `mqtt-broker` by default. Lowercase letters, digits and
   * dashes. The pods of one broker share it; two brokers on one Redis differ in it.
   */
  readonly namespace?: string;
  /**
   * The seconds a message queued for a client that is away lives (QoS 1 and 2 of a persistent
   * session); a whole number from 1. Without it such a message stays until the client takes it or
   * its subscription ends, so a device that never comes back holds its queue for good.
   */
  readonly packetTtlSeconds?: number;
  /** The most queued messages a client gets when it connects; 1000 by default, a whole number from 1. */
  readonly maxSessionDelivery?: number;
}

/** The emitter of mqemitter-redis, as far as it is used here. */
interface StatefulEmitter {
  readonly state: { on(event: 'error', listener: (e: unknown) => void): unknown };
}

const log = logger.named('leyyo.mqtt.AedesRedis');

const NAMESPACE = /^[a-z0-9]+(-[a-z0-9]+)*$/;

/**
 * Several pods of an Aedes broker on one Redis, for `.cluster(...)` of `AedesProvider`:
 * `AedesProvider.create().cluster(AedesRedis.create({ cache: 'mqtt' })).broker({ ... }).attach()`.
 * The persistence (aedes-persistence-redis) keeps the subscriptions, retained messages, sessions,
 * queued messages and wills in Redis; the message queue (mqemitter-redis) carries a publish to the
 * other pods over Redis pub/sub. The Redis is the one of an attached `CacheIoredis`: its URL, TLS,
 * password and transport policy, with three connections of the broker's own made from it (the
 * store, the publishes and the subscriptions; a subscribing connection takes no other command).
 * One server, or a primary with Redis Sentinel (`sentinels` and `name` in `.native(...)` of the
 * cache connection), whose failover the three connections follow together; a Redis Cluster and a
 * proxy are refused. The broker's health check asks
 * the three connections (`check` of what `open` gives) and is critical: a pod whose broker lost
 * Redis refuses its publishers, so it is not ready (`DOWN`) and takes no traffic until Redis is
 * back; it is not restarted (decided by the user, 2026-12-23).
 */
export class AedesRedis implements AedesCluster {
  /** A pod without its Redis refuses its publishers: its health check is critical. */
  readonly isCritical = true;
  private readonly _cache: string;
  private readonly _namespace: string;
  private readonly _packetTtlSeconds: number | undefined;
  private readonly _maxSessionDelivery: number | undefined;

  /**
   * The store of a clustered broker.
   * @throws {DeveloperError} `leyyo.mqtt.aedes-redis.invalid-options` for a wrong namespace,
   * `packetTtlSeconds` or `maxSessionDelivery`.
   */
  static create(options: AedesRedisOptions = {}): AedesRedis {
    return new AedesRedis(options);
  }

  protected constructor(options: AedesRedisOptions) {
    this._cache = options.cache ?? 'main';
    this._namespace = options.namespace ?? 'mqtt-broker';
    if (!NAMESPACE.test(this._namespace)) {
      throw new DeveloperError(
        'leyyo.mqtt.aedes-redis.invalid-options',
        `The namespace "${this._namespace}" of the clustered MQTT broker must be kebab-case`,
        {
          option: 'namespace',
          value: this._namespace,
          hint: 'It is a part of every Redis key and channel of the broker (<cache prefix>:<namespace>:...); a colon or an empty value would break that form.',
          fix: "Pass lowercase letters, digits and dashes: AedesRedis.create({ namespace: 'mqtt-broker' }), or leave it out.",
        },
      );
    }
    this._packetTtlSeconds = this._whole('packetTtlSeconds', options.packetTtlSeconds);
    this._maxSessionDelivery = this._whole('maxSessionDelivery', options.maxSessionDelivery);
  }

  private _whole(option: string, value: number | undefined): number | undefined {
    if (value !== undefined && (!Number.isInteger(value) || value < 1)) {
      throw new DeveloperError(
        'leyyo.mqtt.aedes-redis.invalid-options',
        `The ${option} ${String(value)} of the clustered MQTT broker must be a whole number from 1`,
        {
          option,
          value,
          hint: 'The persistence reads 0 and a negative number as "not set", so such a value would silently mean the default.',
          fix: `Pass a whole number from 1: AedesRedis.create({ ${option}: 3600 }), or leave it out for the default.`,
        },
      );
    }
    return value;
  }

  /**
   * Opens the cache connection when it is not open, makes the three connections of the broker from
   * it and builds the persistence and the message queue on them.
   * @throws {DeveloperError} `leyyo.cache.unknown-connection` (of `@leyyo/cache`) when no cache
   * connection has the name, `leyyo.mqtt.aedes-redis.not-ioredis` when it is not a `CacheIoredis`,
   * `leyyo.mqtt.aedes-redis.topology` for a Redis Cluster or a proxy,
   * `leyyo.mqtt.aedes-redis.sentinel-options` for a Sentinel setup the broker cannot run on.
   * @throws {MqttUnavailableError} When the Redis cannot be reached, by the cache connection or by
   * the broker's own; a Leyyo error of the cache connection (its config) stays as it is.
   */
  async open(): Promise<AedesClusterParts> {
    const connection = this._connection();
    const unavailable = { connection: connection.name, driver: 'aedes-redis', op: 'connect' };
    try {
      await connection.connect();
    } catch (e) {
      // A config or developer error stays one; a failure of the library (ioredis's own error for
      // a server that is away) becomes the 503 of the area.
      throw e instanceof BaseError ? e : MqttUnavailableError.from(e, unavailable);
    }
    // Not a Cluster: the topology was checked.
    const root = connection.native as Redis;
    const prefix = `${connection.prefix}:${this._namespace}:`;
    // Loaded on the first open: a broker that never starts loads neither library.
    const [{ default: persistenceOf }, { default: emitterOf }] = await Promise.all([
      import('aedes-persistence-redis'),
      import('mqemitter-redis'),
    ]);
    // A command of the store or a publish sent while Redis is away fails at once and is never
    // sent later (no offline queue, nothing sent again after a reconnect): a write that reached
    // Redis after its caller was told of the failure would be found by the next try, and a QoS 2
    // message sent again would be answered as a duplicate without ever being published
    // (mqtt-t326). The subscribing connection queues: Aedes has told the client its SUBACK by
    // the time a (P)SUBSCRIBE fails, so the command must still reach Redis when it is back
    // (mqtt-t327); a queued command ends for its caller at the command timeout of the cache
    // connection.
    const sentinel = this._sentinelOptions(root);
    const strict = {
      ...sentinel,
      lazyConnect: true,
      enableOfflineQueue: false,
      autoResendUnfulfilledCommands: false,
    };
    const clients = {
      store: root.duplicate({ ...strict, keyPrefix: prefix }),
      publish: root.duplicate(strict),
      subscribe: root.duplicate({ ...sentinel, lazyConnect: true, enableOfflineQueue: true }),
    };
    const all = Object.entries(clients);
    all.forEach(([role, client]) => {
      this._watch(role, client);
    });
    // Every connect is waited for: one cut while it still connects would end later, on its own.
    const opened = await Promise.allSettled(all.map(([, client]) => client.connect()));
    const failed = opened.find((o) => o.status === 'rejected');
    if (failed !== undefined) {
      all.forEach(([, client]) => {
        client.disconnect();
      });
      throw MqttUnavailableError.from(failed.reason, unavailable);
    }
    // The three as one link: the pod takes messages only while all of them are back (mqtt-358).
    const params = { connection: connection.name, driver: 'aedes-redis' };
    const link = new RedisLink(clients, params, { isFailingOver: sentinel !== undefined });
    // A pod that starts in the middle of a failover may have opened them on two servers.
    if (sentinel !== undefined && !(await link.isOneServer())) {
      all.forEach(([, client]) => {
        client.disconnect();
      });
      throw new MqttUnavailableError(unavailable);
    }
    const ttl = this._packetTtlSeconds;
    const persistence = persistenceOf({
      conn: clients.store,
      ...(this._maxSessionDelivery === undefined
        ? {}
        : { maxSessionDelivery: this._maxSessionDelivery }),
      ...(ttl === undefined ? {} : { packetTTL: () => ttl }),
    });
    new SubscriptionGuard(link, params).protect(persistence);
    const mq = emitterOf({
      pubConn: new ChannelPrefix(clients.publish, prefix).asRedis(),
      subConn: new ChannelPrefix(clients.subscribe, prefix).asRedis(),
    });
    // Its connections tell their errors on `state`; an `error` event without a listener throws.
    // They are logged by the connections' own listeners (`_watch`).
    (mq as unknown as StatefulEmitter).state.on('error', () => undefined);
    log.info('the MQTT broker shares its state through Redis', {
      cache: connection.name,
      prefix,
    });
    return {
      persistence,
      mq,
      check: () => this._check(all, link),
      close: (): Promise<void> => {
        // Aedes ended the two connections of the queue when it closed; the store is left to its
        // owner, and all three are cut when Aedes did not close in time.
        all.forEach(([, client]) => {
          client.disconnect();
        });
        return Promise.resolve();
      },
    };
  }

  /**
   * The three connections for the health check of the broker: one that is not ready (ioredis is
   * reconnecting it) is told by its state without a command, which would only wait in its queue;
   * a ready one answers a `PING` (a subscribing connection takes it too) or is `unanswered`.
   * `DOWN` unless all three answered and the pod takes messages again (`RedisLink`).
   */
  private async _check(
    clients: readonly (readonly [string, Redis])[],
    link: RedisLink,
  ): Promise<MqttBrokerHealth> {
    const states = await Promise.all(
      clients.map(async ([role, client]): Promise<readonly [string, string]> => {
        if (client.status !== 'ready') {
          return [role, client.status];
        }
        try {
          await client.ping();
          return [role, 'ready'];
        } catch {
          return [role, 'unanswered'];
        }
      }),
    );
    return {
      status: link.isUp && states.every(([, state]) => state === 'ready') ? 'UP' : 'DOWN',
      details: { cache: this._cache, redis: Object.fromEntries(states) },
    };
  }

  /**
   * The attached cache connection of the name.
   * @throws {DeveloperError} `leyyo.mqtt.aedes-redis.not-ioredis`,
   * `leyyo.mqtt.aedes-redis.topology`, `leyyo.mqtt.aedes-redis.sentinel-options`.
   */
  private _connection(): CacheIoredis {
    const connection = cache.get(this._cache);
    if (!(connection instanceof CacheIoredis)) {
      throw new DeveloperError(
        'leyyo.mqtt.aedes-redis.not-ioredis',
        `The cache connection "${this._cache}" of the clustered MQTT broker is not an ioredis connection`,
        {
          cache: this._cache,
          driver: connection.tech,
          hint: 'The persistence and the message queue of Aedes are written on ioredis; the node-redis client of @leyyo/cache-redis and the other cache drivers have another API.',
          fix: `Attach a CacheIoredis under this name (CacheIoredis.create('${this._cache}').configure(CACHE_IOREDIS_CONFIG).attach()), or name one: AedesRedis.create({ cache: '<name>' }).`,
        },
      );
    }
    if (connection.topology !== 'standalone') {
      throw new DeveloperError(
        'leyyo.mqtt.aedes-redis.topology',
        `The clustered MQTT broker cannot run on the cache connection "${this._cache}": it is set up for ${connection.topology === 'cluster' ? 'a Redis Cluster' : 'a proxy'}`,
        {
          cache: this._cache,
          topology: connection.topology,
          hint: 'A proxy such as Twemproxy has no pub/sub, which carries the messages between the pods. On a Redis Cluster the persistence looks for the retained messages of a filter with a wildcard by scanning every node itself, and the prefix of the keys does not reach that scan: a new subscriber of such a filter would get no retained message (tried on six nodes, 2026-12-23).',
          fix: 'Point the broker at a single Redis or a primary with Redis Sentinel: a CacheIoredis set up without .cluster() and .proxy().',
        },
      );
    }
    this._checkSentinel(connection);
    return connection;
  }

  /**
   * Sentinel is `standalone` for the cache connection: ioredis takes it from `sentinels` of
   * `.native(...)`. Without an address or the name of the primary ioredis throws an error of its
   * own, which would look like a Redis that is away; a connection to a replica cannot write.
   * @throws {DeveloperError} `leyyo.mqtt.aedes-redis.sentinel-options`.
   */
  private _checkSentinel(connection: CacheIoredis): void {
    const library = connection.$leyyo.library as Partial<RedisOptions> | undefined;
    const sentinels = library?.sentinels;
    if (!Array.isArray(sentinels)) {
      return;
    }
    const role = library?.role ?? 'master';
    const option =
      sentinels.length === 0
        ? 'sentinels'
        : (library?.name ?? '') === ''
          ? 'name'
          : role === 'master'
            ? undefined
            : 'role';
    if (option === undefined) {
      return;
    }
    throw new DeveloperError(
      'leyyo.mqtt.aedes-redis.sentinel-options',
      `The clustered MQTT broker cannot run on the cache connection "${this._cache}": the option ${option} of its Redis Sentinel setup is missing or wrong`,
      {
        cache: this._cache,
        option,
        hint: 'ioredis finds the primary by asking the sentinels for its name, and the broker writes its sessions, retained and queued messages, so it needs the primary and never a replica.',
        fix: "Give the cache connection the addresses of the sentinels and the name of the primary: .native({ sentinels: [{ host, port }], name: 'mymaster' }), without role.",
      },
    );
  }

  /**
   * What the three connections need to follow a failover; `undefined` without Sentinel.
   * - `failoverDetector`: a failover ordered by hand (`SENTINEL FAILOVER`) leaves the old primary
   *   alive, and it takes writes for about ten more seconds before the sentinels make it a
   *   replica and drop them. The connections leave it when the sentinels tell the switch.
   * - `sentinelCommandTimeout`: ioredis has none, so a sentinel that takes the connection and
   *   never answers (frozen with the primary on the same machine) would hold the reconnect for
   *   good; with one the next sentinel is asked.
   */
  private _sentinelOptions(root: Redis): Partial<RedisOptions> | undefined {
    const { sentinels, sentinelCommandTimeout, commandTimeout } = root.options;
    // `null` without Sentinel, which the types of ioredis leave out.
    if (!Array.isArray(sentinels)) {
      return undefined;
    }
    const timeout = sentinelCommandTimeout ?? commandTimeout;
    return {
      failoverDetector: true,
      ...(timeout === undefined ? {} : { sentinelCommandTimeout: timeout }),
    };
  }

  /** Tells the loss and the return of a connection once each; ioredis reconnects on its own. */
  private _watch(role: string, client: Redis): void {
    let isLost = false;
    let hasBeenReady = false;
    const lost = (e?: unknown): void => {
      if (hasBeenReady && client.status !== 'ready' && !isLost) {
        isLost = true;
        log.warn(
          'the MQTT broker lost a Redis connection, reconnecting',
          e instanceof Error ? e : undefined,
          { role },
        );
      }
    };
    client.on('error', lost);
    // A connection left because of a failover, or closed by the server, ends without an error.
    client.on('reconnecting', () => {
      lost();
    });
    client.on('ready', () => {
      hasBeenReady = true;
      if (isLost) {
        isLost = false;
        log.info('a Redis connection of the MQTT broker is back', { role });
      }
    });
  }
}
