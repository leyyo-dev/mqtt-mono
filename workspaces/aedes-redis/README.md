<!-- prettier-ignore-start -->
<!-- banner:start -->
```text
                            ░██      ░██
                            ░██      ░██
░█████████████  ░████████░████████░████████
░██   ░██   ░██░██    ░██   ░██      ░██
░██   ░██   ░██░██    ░██   ░██      ░██
░██   ░██   ░██░██   ░███   ░██      ░██
░██   ░██   ░██ ░█████░██    ░████    ░████
                      ░██
                      ░██

                          ░██
                          ░██
 ░██████  ░███████  ░████████ ░███████  ░███████
      ░██░██    ░██░██    ░██░██    ░██░██
 ░███████░█████████░██    ░██░█████████ ░███████
░██   ░██░██       ░██   ░███░██              ░██
 ░█████░██░███████  ░█████░██ ░███████  ░███████

                        ░██░██
                        ░██
░██░████░███████  ░████████░██ ░███████
░███   ░██    ░██░██    ░██░██░██
░██    ░█████████░██    ░██░██ ░███████
░██    ░██       ░██   ░███░██       ░██
░██     ░███████  ░█████░██░██ ░███████
```
<!-- banner:end -->
<!-- prettier-ignore-end -->

🟩 leyyo
🟩 mqtt
🟩 broker
🟩 aedes
🟩 redis
🟩 experimental
🟩 node-only

🟦 typescript

🟥 x-be-component
🟥 x-mr-child

Stability: experimental, no stability promise yet.

Runtime: Node.js only (aedes-persistence-redis, mqemitter-redis, ioredis).

# @leyyo/mqtt-aedes-redis

Several pods of the broker inside the process (`@leyyo/mqtt-aedes`) behind one address: the
subscriptions, retained messages, sessions, queued messages and wills of Aedes live in Redis
(`aedes-persistence-redis`), and a publish reaches the clients of the other pods over Redis pub/sub
(`mqemitter-redis`). The Redis is the one of a `CacheIoredis` connection of `@leyyo/cache-ioredis`:
one URL, one TLS policy, one place for the password.

```bash
npm install @leyyo/core @leyyo/util-retry @leyyo/cache @leyyo/cache-ioredis @leyyo/mqtt @leyyo/mqtt-aedes @leyyo/mqtt-aedes-redis
```

```ts
CacheIoredis.create('mqtt').configure(CACHE_IOREDIS_CONFIG).attach();

AedesProvider.create()
  .aedes({ authenticate, authorizePublish, authorizeSubscribe })
  .cluster(AedesRedis.create({ cache: 'mqtt' }))
  .broker({ port: 1883, host: '0.0.0.0' })
  .attach();
```

It is opt-in: without `.cluster(...)` the broker keeps everything in the memory of its process, as
before, and installs none of this.

## Options

| Option               | Default       | What it is                                                                                                                                                        |
| -------------------- | ------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `cache`              | `main`        | the name of the attached `CacheIoredis` whose Redis is used                                                                                                       |
| `namespace`          | `mqtt-broker` | the part of every key and channel after the prefix of the cache connection: `<cache prefix>:<namespace>:...`; kebab-case                                          |
| `packetTtlSeconds`   | none          | how long a message queued for a client that is away lives; without it the message stays until the client takes it, so a device that never returns holds its queue |
| `maxSessionDelivery` | 1000          | the most queued messages a client gets when it connects                                                                                                           |

- The pods of one broker share the cache prefix and the namespace; two brokers on one Redis differ
  in one of them and share neither messages nor keys (mqtt-t319). Redis has one channel space for
  all its databases, so the channels carry the prefix too.
- The connection must be a `CacheIoredis` of one server or Sentinel. Another cache driver
  (`leyyo.mqtt.aedes-redis.not-ioredis`: the two libraries are written on ioredis, not on the
  node-redis of `@leyyo/cache-redis`), a Redis Cluster and a proxy
  (`leyyo.mqtt.aedes-redis.topology`) are refused when the broker starts (mqtt-t312).
- The broker opens the cache connection when it is not open yet and makes three connections of its
  own from it, with the same URL, TLS, password and command timeout: the store, the publishes and
  the subscriptions (a subscribing Redis connection takes no other command). So a pod holds four
  connections to Redis with the cache connection's own. The cache connection is checked by the
  transport policy of `@leyyo/core` like every cache connection; the broker adds no setting of its own.
- A Redis that cannot be reached at the start fails the start with `MqttUnavailableError` (503)
  and leaves no listening port (mqtt-t313, mqtt-t314).
- `broker.native` (Aedes) exists once the broker started (`leyyo.mqtt.aedes.not-started` before):
  Aedes is made from the store. `.aedes({ persistence, mq })` next to `.cluster(...)` is refused
  (`leyyo.mqtt.aedes.cluster-conflict`).

## What holds, and what does not

| Event                                      | What happens                                                                                                                                                                                                                                                 |
| ------------------------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| a pod stops, or is replaced by a deploy    | nothing in Redis is lost: its clients connect to another pod and find their session, their queued messages and the retained messages there (mqtt-t316, mqtt-t317)                                                                                            |
| a pod dies                                 | the same; the wills of its clients are published by another pod once its heartbeats stopped, after 3 to 7 minutes with Aedes's `heartbeatInterval` of a minute. A client that drops off a living pod has its will published at once (mqtt-t318)              |
| the same client id connects to another pod | the older connection is closed (mqtt-t320)                                                                                                                                                                                                                   |
| Redis is away for a while                  | told once per connection, and once when it is back; ioredis reconnects and subscribes again (mqtt-t321). Meanwhile a publish with QoS 1 or 2, a subscribe and a connect with a session fail or wait up to the command timeout; QoS 0 between pods is dropped |
| Redis restarts **without its data**        | every retained message, every persistent session with its subscriptions, every queued message and every will is gone. Connected clients keep receiving; a client with `clean: false` that reconnects gets no session and subscribes again                    |

**Redis is the only copy.** Leyyo runs Redis as a cache: in memory, without disk. Under that rule
the persistent sessions and retained messages of a clustered broker survive the pods, not Redis. A
fleet that must not lose a queued command or a retained state when Redis restarts needs a store
that keeps its data: a Redis that persists and fails over (AOF, a replica), a durable persistence
passed as `.aedes({ persistence, mq })` (for example `aedes-persistence-mongodb`), or a broker of
its own (Mosquitto, EMQX, HiveMQ) with `@leyyo/mqtt-js` as its client. This package builds no
durable store. The last row was not run against a server: the test container is shared and is not
restarted.

## Quality of service between pods

- A publish is carried to the other pods by Redis pub/sub, which keeps nothing: a pod whose
  subscribing connection is away at that moment does not get it.
- QoS 1 and 2 with a persistent session (`clean: false`): the message is also queued in Redis for
  every such subscription before it is forwarded, so a subscriber that missed it gets it when it
  next connects, on any pod. Aedes reads the queue at connect only, not while the client stays
  connected.
- QoS 1 and 2 with a clean session: forwarded only. An online subscriber on another pod can miss a
  message while that pod has lost Redis; on one pod it could not.
- QoS 2 is delivered once also when the `PUBLISH` and the `PUBREL` of a client reach different
  pods: the ids in flight are in Redis (mqtt-t315).
- The publisher is acknowledged when its pod handed the message over, not when a subscriber of
  another pod got it; this is MQTT's rule for a broker.
- The order of one publisher is kept; messages of publishers on different pods have no order
  between them.
- Every publish with QoS 1 or 2 costs Redis writes per matching QoS 1 or 2 subscription, and every
  pod keeps all such subscriptions in memory and reads them at its start. The broker's rate is
  Redis's; high-rate telemetry goes with QoS 0 or to a broker of its own.

## Shared subscriptions

Aedes speaks MQTT 3.1 and 3.1.1 and has no shared subscriptions: `$share/<group>/<filter>` is a
plain topic filter there, on one pod and on several. Clustering shares the broker's state, not the
work of its subscribers: every subscriber of a filter gets every message, whichever pod it is on.
Load-shared consumers need an MQTT 5 broker.

## Libraries

- `aedes-persistence-redis` 12 and `mqemitter-redis` 8, loaded when the broker starts.
  `mqemitter-redis` runs on the ioredis of `@leyyo/cache-ioredis`; `aedes-persistence-redis` asks
  for ioredis 5, so npm installs a second copy next to ioredis 6 for it. It gets the connection
  made here and opens none with its own copy.
- Aedes 1.2 names `aedes-persistence-redis` 11 as its optional peer; version 12 is used because it
  shares Aedes's `aedes-persistence` 11 and holds the QoS 2 fix Aedes 1.2 already calls
  (`cleanIncoming`). Pods on 11 and 12 cannot share a Redis: replace all pods at once on such a
  change.
