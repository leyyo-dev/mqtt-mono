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
- The connection must be a `CacheIoredis` of one server. Another cache driver
  (`leyyo.mqtt.aedes-redis.not-ioredis`: the two libraries are written on ioredis, not on the
  node-redis of `@leyyo/cache-redis`), a Redis Cluster, a proxy and Sentinel
  (`leyyo.mqtt.aedes-redis.topology`, with `topology` in its params: `cluster`, `proxy` or
  `sentinel`) are refused when the broker starts, before a connection opens (mqtt-t312,
  mqtt-t368). None of the three has an option that lets it through. A proxy has
  no pub/sub. On a Redis Cluster the broker ran (publishes between pods, sessions, wills), but a
  new subscriber of a filter with a wildcard got no retained message: the persistence scans the
  nodes itself for them, and the prefix of the keys does not reach that scan
  (`docs/decisions.md`, 2026-12-23). Sentinel (`sentinels` in `.native(...)` of the cache
  connection, also an empty list) is refused until it has been run (decided by the user,
  2026-12-23): the broker never ran on it, so what its three connections, their subscriptions
  and the QoS 2 messages in flight do during a failover is not known. The same cache connection
  still works as a cache; only the broker refuses it. For a Redis that fails over, give the
  broker one address that follows the primary (a managed Redis with a primary endpoint, a Service
  in front of the primary).
- The broker opens the cache connection when it is not open yet and makes three connections of its
  own from it, with the same URL, TLS, password and command timeout: the store, the publishes and
  the subscriptions (a subscribing Redis connection takes no other command). So a pod holds four
  connections to Redis with the cache connection's own. The cache connection is checked by the
  transport policy of `@leyyo/core` like every cache connection; the broker adds no setting of its own.
- While Redis is away the store and the publishing connection refuse a command at once and never
  send it later; the subscribing connection keeps a (P)SUBSCRIBE and sends it when Redis is back
  ("What holds, and what does not").
- The three connections are one link: a pod takes a message only while all three are ready and
  the subscribing one has its subscriptions in Redis again (it answered a `PING` sent after its
  reconnect). They come back one by one, and a pod that worked with a part of them acknowledged
  QoS 2 messages it never delivered. While the link is down the store and the publishing
  connection refuse a command at once, as while they are away themselves; the pod logs
  `the Redis connections of the MQTT broker are all back; it takes messages again` once it is up
  (mqtt-t326, mqtt-t359).
- Health: the check of the broker (`mqtt-broker-<name>`, registered by `MqttBrokerHost` of
  `@leyyo/mqtt`) asks the three connections. One that is reconnecting is told by its state, a
  ready one answers a `PING`; unless all three answer and the link is up the check is `DOWN` with
  `{ cache, redis: { store, publish, subscribe } }` in its details (mqtt-t329).
- **A pod whose broker lost Redis is not ready** (decided by the user, 2026-12-23): the check is
  critical (`isCritical` of `AedesRedis`, mqtt-t367, mqtt-t369), so the readiness report of the
  service is `DOWN`, `/infra/ready` answers 503 and Kubernetes sends the pod no new connection
  until Redis is back; then it is `UP` again by itself. A pod without its three connections
  refuses its publishers and closes every client that connects, so traffic sent to it would only
  fail. What follows from it:
  - The pod is **not restarted**: the liveness probe asks no check, and a restart would not bring
    Redis back.
  - Readiness is the pod's, not the broker's: the HTTP and other endpoints of the same service
    get no traffic either while the broker has lost Redis. A service that must keep answering
    without its broker runs the broker in a service of its own.
  - Every pod shares the Redis, so all of them are not ready at once and the Service has no
    endpoint. A connection that is already open is not closed by the broker (keep-alive needs no
    Redis); whether it survives depends on what stands in front: kube-proxy leaves open TCP
    connections of an endpoint it removed, a load balancer that drains unready targets cuts them.
  - The broker of one pod (no `.cluster(...)`) depends on nothing: its check stays non-critical,
    as before.
- A Redis that cannot be reached at the start fails the start with `MqttUnavailableError` (503)
  and leaves no listening port (mqtt-t313, mqtt-t314).
- `broker.native` (Aedes) exists once the broker started (`leyyo.mqtt.aedes.not-started` before):
  Aedes is made from the store. `.aedes({ persistence, mq })` next to `.cluster(...)` is refused
  (`leyyo.mqtt.aedes.cluster-conflict`).

## What holds, and what does not

| Event                                      | What happens                                                                                                                                                                                                                                                                    |
| ------------------------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| a pod stops, or is replaced by a deploy    | nothing in Redis is lost: its clients connect to another pod and find their session, their queued messages and the retained messages there (mqtt-t316, mqtt-t317)                                                                                                               |
| a pod dies                                 | the same; the wills of its clients are published by another pod once its heartbeats stopped, after 3 to 7 minutes with Aedes's `heartbeatInterval` of a minute. A client that drops off a living pod has its will published at once (mqtt-t318)                                 |
| the same client id connects to another pod | the older connection is closed (mqtt-t320)                                                                                                                                                                                                                                      |
| Redis is away for a while                  | told once per connection, and once when it is back; ioredis reconnects and subscribes again (mqtt-t321), and the health check of the broker is `DOWN` meanwhile, so the pod is not ready and gets no new connection (mqtt-t329, mqtt-t369). What clients see meanwhile is below |
| Redis restarts **without its data**        | every retained message, every persistent session with its subscriptions, every queued message and every will is gone. Connected clients keep receiving; a client with `clean: false` that reconnects gets no session and subscribes again                                       |

While Redis is away (mqtt-t325 to mqtt-t328, through a proxy that cuts the connections to Redis):

| A client                                                                 | What happens                                                                                                                                                                                          |
| ------------------------------------------------------------------------ | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| stays connected and sends nothing                                        | keeps its connection (keep-alive needs no Redis); it receives nothing, also from publishers of its own pod: every message goes through Redis                                                          |
| publishes with QoS 0                                                     | the message is dropped and the publisher's connection is closed (mqtt-t325)                                                                                                                           |
| publishes with QoS 1                                                     | gets its PUBACK, then the message is dropped and the connection is closed: Aedes acknowledges QoS 1 before it publishes, so **an acknowledged QoS 1 message can be lost** (mqtt-t325)                 |
| publishes with QoS 2                                                     | gets no PUBREC and its connection is closed; a client that sends the message again in its session once Redis is back has it delivered once (mqtt-t326)                                                |
| subscribes (clean session)                                               | gets its SUBACK at the command timeout of the cache connection and stays; it gets no retained message for that subscribe (logged), and the subscription takes messages once Redis is back (mqtt-t327) |
| connects, with a clean or a persistent session                           | is closed without a CONNACK; once Redis is back a persistent session is found with its subscriptions and what was queued for it (mqtt-t328)                                                           |
| had a command of the broker on its way to Redis at the cut               | is closed, like a publisher                                                                                                                                                                           |
| publishes or connects while only a part of the three connections is back | is closed, as while Redis is away: the pod takes messages again when all three are back and it is subscribed again (mqtt-t359)                                                                        |

A device that reconnects by itself keeps trying and gets in when Redis is back. A command of the
store never reaches Redis after its client was told of the failure: a QoS 2 message whose record
arrived late would be answered as a duplicate when sent again, and never be published.

**Redis is the only copy.** Leyyo runs Redis as a cache: in memory, without disk. Under that rule
the persistent sessions and retained messages of a clustered broker survive the pods, not Redis. A
fleet that must not lose a queued command or a retained state when Redis restarts needs a store
that keeps its data: a Redis that persists (AOF) behind one address, a durable persistence
passed as `.aedes({ persistence, mq })` (for example `aedes-persistence-mongodb`; one pod, or
with a message queue that crosses the pods), or a broker of its own (Mosquitto, EMQX, HiveMQ)
with `@leyyo/mqtt-js` as its client. **Leyyo offers no durable persistence of its own for the
clustered broker** (decided by the user, 2026-12-23): Redis is the one store of `.cluster(...)`,
and none on a document or SQL connection is planned. The last row was not run against a server: the test container is shared and is not
restarted.

## Quality of service between pods

- A publish is carried to the other pods by Redis pub/sub, which keeps nothing: a pod whose
  subscribing connection is away at that moment does not get it. A pod never publishes into a
  Redis in which it is not subscribed itself: its publishers are refused until it is (mqtt-t359).
- QoS 1 and 2 with a persistent session (`clean: false`): the message is also queued in Redis for
  every such subscription before it is forwarded, so a subscriber that missed it gets it when it
  next connects, on any pod. Aedes reads the queue at connect only, not while the client stays
  connected.
- QoS 1 and 2 with a clean session: forwarded only. An online subscriber can miss a message while
  its pod has lost Redis and the publisher's pod has not; on one pod without a cluster it could
  not.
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
