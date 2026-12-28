# Decisions

## 2026-11-08: client connections are data sources

1. **Clients on `dsr`.** MQTT client connections are data sources (the leyyo `dsr` rule), like the
   connections of pubsub-mono and broker-mono: the base class `Mqtt` became
   `MqttBase<N, O extends MqttOptions, C = O>`, its setup `MqttSetup<D, O, C = O, L = never>` with
   `.configure(...)` (required, once: the options, or the config's FQN token, class or an arrow
   returning it, read at bootstrap), `.native(...)` (optional, once: the library's own options; the
   options win with a warning), `.attach()` and the internal `$leyyo.build()`. Options are read
   only when a connection opens, never in a constructor.
2. **`main`.** The default name is `main` (`MQTT_DEFAULT_NAME`) for `create()`, the pool and the
   subscribers and publishers without `mqtt`; it was `default`.
3. **Shared options.** `MqttOptions` (`prefix`, the old `.mqtt(...)`) are fields of every driver's
   options and config (`MQTT_JS_PREFIX`, `MQTT_AWS_PREFIX`).
4. **The memory server.** `MemoryMqtt` became `MqttMemory`; it has no config and takes options only
   (`dsr.6.1`): `.configure({ hasProperties: false })` was `.memory(...)`.
5. **`@leyyo/mqtt-js`.** `@leyyo/mqtt-mqttjs` was renamed to `@leyyo/mqtt-js` (`workspaces/js`), so
   its names follow `dsr.2.2`: `MqttJs`, `MqttJsSetup`, `MqttJsOptions`, `MqttJsConfig`,
   `MQTT_JS_CONFIG`, keys `MQTT_JS_*` (was `MQTT_*`). MQTT.js reads `MQTTJS_SOCKS_PROXY`; it is the
   alias of `MQTT_JS_SOCKS_PROXY`.
6. **`@leyyo/mqtt-aws`.** `AwsIotMqtt` became `MqttAws` (`MqttAwsSetup`, `MqttAwsOptions`,
   `MqttAwsConfig`, `MQTT_AWS_CONFIG`, keys `MQTT_AWS_*`, `AWS_REGION` the alias of the region).
   The config implements `MqttAwsConf`; the options add the SigV4 credentials as an object
   (`dsr.3.5`). `auth` (`x509`, `sigv4`, `none`) says how it signs in; the client config of
   aws-crt goes to `.native(...)` (was `.aws(...)`).
7. **The broker stays a provider.** `@leyyo/mqtt-aedes` runs a broker inside the process; it is a
   provider of the `mqtt-broker` area (`prv`), not a data source, and keeps its setup
   (`.broker(...)`, `.aedes(...)`) and its default name.
8. **Developer errors.** `leyyo.mqtt.mqttjs.not-connected` and `leyyo.mqtt.aws.not-connected` became
   `leyyo.mqtt.not-open`; `leyyo.mqtt.mqttjs.missing-url` and `leyyo.mqtt.aws.missing-endpoint` are
   gone (a missing key is a `ConfigLoadError`, the options type requires the field). New:
   `leyyo.mqtt.missing-options`, `leyyo.core.config.no-config`, `leyyo.core.config.wrong-config`,
   `leyyo.mqtt.js.invalid-protocol-version`.
9. **The stereotype.** The sub-kind is the driver of the package name: `mqtt:js` (was
   `mqtt:mqttjs`), `mqtt:aws` (was `mqtt:aws-iot`).

## 2026-11-08: hooks

Following `docs/hooks.md` of leyyo/common-mono: `mqtts.hook(...)` takes a hook of the area
(`opened`, `closed`) or a transport (`mqtt.opened`, `mqtt.closed`); the base sends `opened` after a
successful `connect()` and `closed` from `close()`, through `sourceHookTool` of `@leyyo/core`, so
every driver has them. Secrets of the driver's config go out as HMAC digests; nothing is built
without a hook; a hook never fails the work. Only the clients (`MqttBase`); the in-process broker of
`@leyyo/mqtt-aedes` is a provider and has no hook. `closed` is sent only for a connection that
opened.

## 2026-11-12: the in-process broker in a task run

In a task of `leyyo run` (`tasks.isTask` of `@leyyo/core`) `MqttHost` subscribes no subscriber,
but the in-process broker of `@leyyo/mqtt-aedes` (`MqttBrokerHost`) still listens (the user's
decision): the process's own connections may point at it, and a task that publishes would fail
without it.

## 2026-11-27: connections open on their first use

Following `dsr.3.8` of the leyyo rules:

1. **When a connection opens.** A client connection opens at bootstrap only when a subscriber uses
   it or it is eager (`eager` of the options, `MQTT_{DRIVER}_EAGER`, the area's `MQTT_EAGER`);
   otherwise on its first publish or other call. Its config is still read and checked at
   bootstrap. The in-process broker (`MqttBrokerProvider`, `direction` `inbound`) always listens
   at bootstrap.
2. **Held subscribers.** `listeners: false` (`MQTT_{DRIVER}_LISTENERS`, the area's
   `MQTT_LISTENERS`) holds the subscribers of a connection back until `mqttSubscribers.start(...)`;
   `mqttSubscribers.held(...)` lists them, and the health check shows them under `held`. The area
   keys (`MqttConfig`, `MQTT_CONFIG`) win over a connection's own.
3. **Direction.** `MqttBase.direction` is `mixed`; a subscriber on an `outbound` driver is
   `leyyo.core.connections.inbound-on-outbound` at bootstrap.
4. **The library on open, the SDK on `/sdk`.** The drivers load MQTT.js and aws-crt when a
   connection opens and re-export them only from `/sdk`: `mqttjs` from `@leyyo/mqtt-js/sdk`,
   `awsCrt` from `@leyyo/mqtt-aws/sdk` (they were exported from the main entries). Aedes stays on
   the main entry of `@leyyo/mqtt-aedes`, which always listens.
5. **The memory server opens at bootstrap.** `MqttMemory` loads nothing and opens nothing real, so
   it opens at bootstrap unless `eager: false` (or `MQTT_EAGER=false`) says otherwise: a test
   finds it open at once. A driver sets this in `static defaultEager` (`false` on `MqttBase`).

## 2026-11-27: lazy subscribers

`mqttSubscribers.lazy(entry, options)` (broker-309) declares a subscriber by the FQN of a unit
entry, through `lazyHost` of `@leyyo/core`, as `listeners.lazy` of leyyo/broker-mono does:

1. **It subscribes at start.** Only the class is deferred, not its subscription, so a shared group
   has its member and no message is missed while the class is not loaded; the filters and options
   are therefore declared in `mqttSubscribers.lazy`, read without importing the class, and the
   class carries none (`leyyo.mqtt.lazy-declared-twice` otherwise).
2. **A subscription per filter.** The filters share one QoS, group and format, declared once, and
   each makes a subscription of its own, routed to the method of its filter, so a class whose
   methods name one filter each subscribes as its decorated or `@Lazy()` form does, one
   subscription per `@OnTopic` method: a message that matches two filters reaches both methods
   (common-1475). A class that needs several QoS, groups or formats takes several classes, or
   `@Lazy()` with the options on its methods.
3. **A failed load is a failed handler.** The message is logged and acknowledged, as for every
   failing handler (MQTT has no negative acknowledgement and no dead letter), and the next message
   loads again; the subscription never stops for it. Lazy fits rare or heavy subscribers whose
   messages may be lost while a deploy is broken.

## 2026-11-27: a consumer span per message

With a tracer plugged into the core (`@leyyo/app-otel`), each message a subscriber handles runs in a
span that continues the publisher's trace (broker-329, as in leyyo/broker-mono, leyyo/queue-mono and
leyyo/pubsub-mono):

1. **Named after the filter.** The span is `process <filter>`, the filter of the subscription that
   matched, never the concrete topic: topics hold device ids without bound, and span names are
   grouped by name.
2. **Set in the base around the handler.** The handler's span is its child, the lines written after
   the handler carry the trace, and every driver gets it without code of its own.
3. **MQTT 3.1.1 starts its own traces.** It has no user properties, so a message carries no trace
   context.

## 2026-11-27: `@Lazy()` subscribers

A class marked `@Lazy()` of `@leyyo/core` (common-1475) keeps its declaration on its class, as
`@Lazy()` listeners of leyyo/broker-mono do:

1. **The record is read at start.** `leyyo extract` writes the arguments of `@MqttSubscriber` and of
   each `@OnTopic` as written (`@OnTopic` keeps them with `lazyRecords.keepArgs`, so the loaded
   class compares alike), and the start subscribes from them without importing the class.
2. **One subscription per method.** A recorded subscriber subscribes as an eager class does, each
   `@OnTopic` method with its own QoS, group and format, since the record keeps them per method;
   `mqttSubscribers.lazy` declares the options once and makes one subscription per filter with
   them.
3. **A stale record is a warning.** A message of a filter the class dropped fails like a failing
   handler (logged and acknowledged) instead of passing unhandled; a class with both a record and
   `mqttSubscribers.lazy` stops the start, since it is declared once.
4. **Inherited handlers count.** The record holds the `@OnTopic` methods of the class and of the
   classes of the package it extends, as `lazyRecords.hostDataOf` reads the loaded class: a
   decorated override replaces the base's handler, an undecorated one keeps it. A base outside the
   package is a `leyyo extract` problem, since its decorators cannot be read from the source.

## 2026-11-28: publishers in an isolated worker

In an isolated worker of `@leyyo/core` a publish (`@PublishTopic`, `publish`) goes to the main
thread's connection of the same name through `isolated.relay` (`leyyo.mqtt.publish`, common-1463);
`MqttHost` opens nothing there, and `MqttBrokerHost` starts no broker inside the process, so two
threads never bind one port; the worker publishes as it would on the main thread. A connection of
its own in the worker would cost its start on every run, add a client to the server per worker
alive, and make a second copy of the headers, metrics and policies; the relay costs about 25 to 27 µs (`bench/relay.bench.ts` of the base, 2026-12-16) a
publish against the tens of milliseconds a worker costs anyway. The data crosses as the JSON the
connection would send, not as a structured clone, which would drop the methods of a class (a
`toJSON`). The calls are made on the main thread in the order of the worker, in the context of its
call. Only the producers are relayed; the calls that read or manage the server (`clearRetained`)
stay on the main thread, and a publish the main thread began is not stopped by an abort of the
worker's call, since it may already be on the wire. `text` and `binary` data cross as they are.

## 2026-12-02: subscribers come back through the restore of their connection

The subscribers that wait for an optional connection that is down subscribe through
`ConnectionSpec.restore` of `@leyyo/core` (common-1590): the core runs `MqttHost`'s restore each
time the connection is back, by a background try or by an operation's success, and runs it again
with backoff (1 s doubling up to 30 s) while it fails, whatever the error. Before, the probe
mounted them, and one error other than a 503 (a refused subscription, a quota) dropped the
subscriber for good while the health check said `UP` (review 2, 10d-03). A subscriber that cannot
subscribe now keeps waiting with its registration (the 10d-01 change), so a message the server
queued for a persistent session still finds its handler; the check is `DOWN` with `waiting` and
`connection: 'restoring'` until all are subscribed. A developer error (`leyyo.mqtt.duplicate-filter`)
never heals: that subscriber is dropped and logged as `error`. A refused subscription (403) is
tried again without a cap, at most every 30 s; the `DOWN` check is what tells an operator.

## 2026-12-02: subscription identifiers come from the filters (mqtt-235)

The subscription identifier of a subscriber was the next number on its connection, so it followed
the order of the subscribers: a deploy that added, removed or reordered them gave them other ids,
and the messages a persistent session had queued with the old ids named no subscriber (or another
one) and were acknowledged without a handler. The id is now the 32-bit FNV-1a hash of the
subscriber's wire filters (sorted, joined, with the prefix and the `$share` part), mapped to
1..268435455; the same filters get the same id in every process. A collision on the connection
takes the next free id, which may follow the order again; the chance is about n²/2²⁹ for n
subscribers. As a net under both, `receive` takes the server's ids only when each names a
subscriber whose filter matches the topic; otherwise the message goes to every subscriber whose
filter matches. That may deliver a message twice when the server sent a copy per subscription and
one copy carries an old id, which at-least-once allows; dropping it was worse.

## 2026-12-02: no persistent session with held-back listeners (mqtt-236)

Subscribers held back at start (`listeners: false`) register only at `mqttSubscribers.start`. A
connection that opens earlier (eager, or a publish) with a persistent session gets the session's
queue at once, and those messages would be acknowledged with no handler. Holding them
unacknowledged until the start was the other way, but MQTT.js handles one packet after the other,
so one held message stops every subscriber of the connection, and the start may never come. The
user decided (2026-12-02) to refuse the combination at start: `prepare` throws
`leyyo.mqtt.persistent-held-back` (a developer error naming the fix: a clean session, or the
listeners on). The driver tells whether it keeps a persistent session (`hasPersistentSession()`):
MQTT.js by `clean: false` (the option or `.native(...)`), aws-crt by a `sessionBehavior` of
`RejoinPostSuccess` or `RejoinAlways` in `.native(...)`.

## 2026-12-19: the deadline of a message (server-441)

A publish may give its message a deadline (`deadline` of `MqttPublishInput` and of a
`@PublishTopic` call, a `Date` or epoch milliseconds). `@leyyo/core` 2.0.266 writes and reads it
(`callDeadline.toMessage` / `fromMessage`, the `Deadline` header in ISO 8601 UTC); queue-mono
decided the same on the same day (its decision 23).

1. **A time, per message.** The header holds a time, not a time left: a message waits in a broker
   or a session for a time nobody knows when it is written. It is given per publish and never
   taken from the publishing call's deadline (`Request-Timeout`), which would end every message
   with the request that published it.
2. **In the base, as a user property.** `_wire` writes it where the correlation id and the data
   version are written, in lower case (`deadline`) like them, and the name is reserved; every
   driver, the memory one included, gets it without code of its own. MQTT 3.1.1 has no user
   properties, so a publish with a deadline is refused there (`leyyo.mqtt.no-properties`): sent
   without it, no subscriber would learn of it.
3. **A late message is acknowledged without its handler.** MQTT has no dead letters, no failed
   list and no negative acknowledgement a client could use to give a message back, so the only way
   the repository gives up on a message is the one of an unreadable payload, an invalid
   `data-version` and a full subscriber: acknowledged, logged and counted. A late message takes
   it: a warning in the message's context (with its trace) and the result `expired` of
   `mqtt_messages_received_total`, without a duration. queue-mono keeps such a job in `failed`,
   because a queue has that place. **To confirm by the user:** acknowledged and dropped as the end
   of a late message.
4. **In time, the handler's call has the deadline.** `callDeadline.remainingMs` and `signal` hold
   the time left and outgoing calls send it on. The handler's `signal` is not aborted at the
   deadline: `handlerTimeoutMs` ends a handler, and one that wants to stop at the deadline passes
   `callDeadline.signal` on. A value that is no ISO 8601 UTC time is ignored and the message
   handled: devices write anything, and a malformed header should not lose a message.
5. **The Message Expiry Interval is left alone.** MQTT 5 has its own expiry (a PUBLISH property,
   whole seconds): the broker discards a message it still holds for a session after the interval
   and forwards the rest of it. The two differ: the deadline is checked by the subscriber, on its
   clock, to the millisecond, also for a message that sat in its own backlog (`maxPending`); the
   interval is enforced by the broker only, for the messages it still holds, and it also removes a
   retained message, which a deadline does not. Setting the interval from the deadline would save
   the broker from keeping dead messages for sessions that are away, but it needs a new field of
   `MqttWireOutgoing` written by every driver (MQTT.js, aws-crt, the memory server) and it makes
   a retained message vanish at its deadline, which nobody asked for. Answered on 2026-12-23 (below): the interval is set
   from the deadline, for every message.

## 2026-12-23: the Message Expiry Interval from the deadline (server-441)

The open question of 2026-12-19 (point 5) was decided by the user with one rule for a late message
on every transport: it is not run, not retried and not dead-lettered, but acknowledged, logged
once and counted as `expired` (what mqtt did already), and mqtt sets the Message Expiry Interval
on MQTT 5, so the broker drops the message itself.

1. **Where.** `_wire` of the base computes it when the publish has a `deadline` and the
   connection has properties: `expirySeconds` of `MqttWireOutgoing`, the time left in whole
   seconds, rounded up (the broker never drops a message the subscriber would still handle), at
   least 1 (a deadline that passed still gets an interval: 0 is never sent, since servers differ in
   how they read a zero interval) and at most 4 294 967 295 (four bytes). MQTT.js sends it
   as `properties.messageExpiryInterval`, aws-crt as `messageExpiryIntervalSeconds`; the memory
   server keeps it in `native.published` and does not enforce it.
2. **Both checks stay.** The `deadline` user property is still sent and the subscriber still
   checks it (`_expire`): the broker counts whole seconds, on its clock, only for what it still
   holds, and forwards the rest of the interval with the message.
3. **Every message, retained too.** A retained message with a deadline leaves the server at its
   deadline. No subscriber of Leyyo would handle it past it anyway, and a device that reads
   retained messages without the check no longer gets a stale one. A publisher that wants a
   retained message to stay gives it no deadline.
4. **MQTT 3.1.1.** Nothing changes: it has no properties, and a publish with a deadline is
   refused there as before (`leyyo.mqtt.no-properties`).
5. **`.native(...)`.** The drivers have no per-publish native options, so nothing else sets the
   interval of a publish; a message without a deadline has none.

## 2026-12-23: several pods of the Aedes broker on Redis (mqtt-5)

The broker inside the process kept everything in memory, so one pod ran it. `.cluster(...)` of
`AedesProvider` takes a shared store, and `@leyyo/mqtt-aedes-redis` (`AedesRedis`) is the one on
Redis. It is opt-in; without it nothing changed. The decisions below were taken by Claude while
doing the todo item, none of them by the user yet.

1. **The two libraries, not code of our own.** `aedes-persistence-redis` and `mqemitter-redis` are
   taken. Both accept connections made elsewhere (`conn`; `pubConn` and `subConn`), so they open
   none with options of their own. Writing the persistence on the cache contract was the other way:
   the contract has keys with a time to live, and the persistence needs hashes, lists, sets, scans
   and pub/sub, and holds the QoS 2 state whose mistakes are duplicates and lost messages. About
   600 lines of it would be written and kept in step with Aedes by us.
2. **On `@leyyo/cache-ioredis`, not `@leyyo/cache-redis`.** The todo named `@leyyo/cache-redis`;
   its client is node-redis, and both libraries call the ioredis API (`getBuffer`,
   `hscanBufferStream`, the `messageBuffer` event). The connection is an attached `CacheIoredis`,
   as BullMQ of leyyo/queue-mono takes one: its URL, TLS, password, transport policy and command
   timeout. Another cache driver is refused (`leyyo.mqtt.aedes-redis.not-ioredis`).
3. **Three connections of the broker's own**, made with `duplicate()` of the cache connection's
   client: the store, the publishes and the subscriptions. The cache client itself is not handed
   over: the persistence disconnects its connection when it is destroyed, a subscribing connection
   takes no other command, and the cache client runs without an offline queue, while the libraries
   send commands during a reconnect and end a connection with `QUIT`. The copies queue; a queued
   command still ends at the command timeout.
4. **A prefix on keys and channels**: `<cache prefix>:<namespace>:`, `mqtt-broker` by default. Keys
   get it through ioredis's `keyPrefix`. Channels do not (Redis has one channel space, and
   `keyPrefix` does not reach them), and `MQEmitterRedisPrefix` of the library keeps one wrapped
   listener per callback while Aedes registers one callback for every filter of a client, so an
   unsubscribe leaves the first listeners behind. The two connections of the queue are therefore
   wrapped (`ChannelPrefix`): only the channel names change. It depends on the six methods the
   library calls on a connection; mqtt-t315 and mqtt-t319 fail when that changes.
5. **Aedes is made at the start with a cluster.** The store needs an open connection, which exists
   after bootstrap began; `new Aedes(...)` in the constructor would need it at setup. So with
   `.cluster(...)` the ports are bound, the store is opened and Aedes is made, at each start, and
   `native` throws before the first one. Without a cluster Aedes is made in the constructor as
   before.
6. **The close does not wait for a lost Redis.** Aedes ends its message queue with `QUIT` and waits
   for the connections to end; ioredis refuses the command or stops without an `end` when the
   server is away. The wrapper cuts such a connection and tells the library it ended, and the
   provider releases the store after 5 seconds whatever Aedes did.
7. **One server or Sentinel.** A proxy has no pub/sub. A Redis Cluster would work in the libraries
   (`conn` with `cluster: true`, a `Cluster` for the queue) but was not run here, so it is refused
   (`leyyo.mqtt.aedes-redis.topology`) instead of half supported.
8. **What a Redis restart loses is said, not hidden.** Redis is the only copy of the retained
   messages, the persistent sessions, the queued messages and the wills. Redis runs as a cache
   (in memory, without disk), so they survive the pods and not Redis. No durable store is built:
   the broker is experimental, and a fleet that depends on persistent sessions takes a Redis that
   persists, a durable persistence through `.aedes({ persistence, mq })`, or a broker of its own.
   **To confirm by the user:** whether a durable persistence of Leyyo's own (on a document or SQL
   connection) is wanted.
9. **No default for `packetTtlSeconds`.** Without it a queued message stays until its client takes
   it, as in the library and in the memory persistence. A default would drop messages a team did
   not ask to drop; the README says a device that never returns holds its queue.
10. **Shared subscriptions are not added.** Aedes is MQTT 3.1.1; `$share/...` is a plain filter on
    one pod and on several.
11. **`aedes-persistence-redis` 12**, while Aedes 1.2 names 11 as its optional peer: 12 shares
    Aedes's `aedes-persistence` 11 (11 brings its own 10) and has `cleanIncoming`, which Aedes 1.2
    calls. It depends on ioredis 5, so a second copy of ioredis is installed for it; it is given
    the connection and opens none.

## 2026-12-23: the clustered broker while Redis is away, its health and its topologies (mqtt-324)

What the first round left open, tried through a proxy that cuts Redis off and on `ly-redis-cluster`.
The decisions below were taken by Claude while doing the todo item, none of them by the user yet.
Decision 3 of the entry above (all three connections queue) and its decision 7 (Sentinel named as
supported) are replaced by 2 and 5 here.

1. **The health check is the broker's, non-critical.** `MqttBrokerProvider.checkHealth()` fails
   with `MqttUnavailableError` while the broker does not listen; `MqttBrokerHost` registers it as
   `mqtt-broker-<name>` through `healthChecks` of `@leyyo/core`. `AedesProvider` adds what its
   cluster answers (`check` of `AedesClusterParts`, optional), and `AedesRedis` answers from its
   three connections: the state of one that is not ready, a `PING` on a ready one (a subscribing
   connection takes it), `DOWN` unless all three answer. Non-critical like every connection of
   the area and of the other areas: the service is `DEGRADED`, not `DOWN`. A pod taken out of the
   load balancer would drop the clients that are connected and idle, and every pod has lost the
   same Redis, so none would be left. **To confirm by the user:** whether a broker without its
   Redis should make the pod not ready instead.
2. **The store and the publishing connection do not queue; the subscribing one does.** With
   ioredis's offline queue a command sent while Redis was away failed for its caller at the
   command timeout and was still sent when Redis came back. Seen in a test: the record of a QoS 2
   message (`incomingStorePacket`) landed after its publisher had been closed; the publisher sent
   the message again, Aedes found the record, answered PUBREC as for a duplicate and never
   published it. The message was lost with a completed QoS 2 exchange. So the store and the
   publishing connection run with `enableOfflineQueue: false` and
   `autoResendUnfulfilledCommands: false`: a command fails at once and is never sent later
   (mqtt-t326). The subscribing connection keeps its queue: Aedes has sent the SUBACK by the time
   a (P)SUBSCRIBE fails and never asks again, so the command must reach Redis when it is back
   (mqtt-t327). The cost: a client whose command was on its way at the cut is closed, where it
   waited before.
3. **Aedes's unguarded retained stream gets a listener.** After the SUBACK Aedes pipes the stream
   of retained messages to the subscriber without an `error` listener; a store that fails the read
   ended the process with an uncaught exception (seen with a subscribe while Redis was away).
   `AedesProvider` gives the streams of every persistence it runs (`.cluster(...)` and
   `.aedes({ persistence })`) a listener that logs (mqtt-t332). The subscriber gets no retained
   message for that subscribe and is not told; closing it was the other way, and Aedes has no
   hook for it.
4. **A Redis Cluster stays refused.** Tried on six nodes (`ly-redis-cluster`, three primaries)
   with the store as `conn` with `cluster: true` and two `Cluster` copies for the queue, under
   the key prefix. Publishes between pods with QoS 0, 1 and 2, a persistent session that moves,
   wills and the takeover of a client id worked: classic pub/sub reaches every node of a cluster,
   and the persistence sends one key per command there. What broke: the retained messages of a
   filter with a wildcard. In cluster mode the persistence stores a key per retained message and
   finds them by `scanBufferStream({ match: 'retained:<prefix>*' })` on each primary's own
   client (`cluster.nodes('master')`). ioredis's `keyPrefix` is applied by the `Cluster` to key
   arguments only: the node clients have none, the `MATCH` pattern gets none, and the keys that
   come back would carry it. So the scan finds nothing and a new subscriber of `state/#` gets no
   retained message (mqtt-t316 failed there), while a filter without a wildcard is read by key
   and works. Without the prefix it would work, and two brokers or a cache on one cluster would
   share keys (decision 4 of the entry above). Wrapping the node clients of the library was the
   other way: code of ours inside the library's cluster path, for a broker that is experimental.
   The hint of `leyyo.mqtt.aedes-redis.topology` says the reason.
5. **Sentinel is neither refused nor verified.** The catalog has no Sentinel. A `CacheIoredis`
   with `sentinels` in `.native(...)` is `standalone` for the cache connection and so for the
   broker; `duplicate()` keeps the sentinels, and `mqemitter-redis` skips the hello channel of
   Sentinel. It was not run, and the README says so instead of naming it as supported. Refusing
   it would take the usual way to a Redis that fails over from a broker whose only copy is Redis.
6. **What the tests show while Redis is away** is in the README of `@leyyo/mqtt-aedes-redis`: a
   QoS 0 and a QoS 1 publish are dropped and the publisher is closed, the QoS 1 one after its
   PUBACK (Aedes acknowledges QoS 1 before it publishes; this is Aedes's order, not changed here);
   a QoS 2 publish gets no PUBREC and is delivered once when sent again; a subscribe is answered
   at the command timeout and works when Redis is back; a connect is closed without a CONNACK.

## 2026-12-23: three losses the load showed in the clustered broker, and tests that wait on events (mqtt-358)

The real-server tests of `@leyyo/mqtt-aedes-redis` failed under machine load (`mqtt-t317`,
`mqtt-t326`, `mqtt-t328`). Each failure was traced on the wire before anything was changed; one
was a test that waited on the wrong thing, two were defects of the broker that the load only made
likely. The decisions below were taken by the agent while doing the todo item, none of them by
the user yet.

1. **The three Redis connections are one link (`RedisLink`, mqtt-t326, mqtt-t359).** After an
   outage ioredis brings the store, the publishing and the subscribing connection back one by
   one, and MQTT.js sends the QoS 2 message of its session again as soon as it gets a CONNACK.
   Seen in `mqtt-t326`, with a completed PUBREC and PUBCOMP and no delivery after 20 s:
   - the store was back before the publishing connection: Aedes stored the message, the publish
     was refused, the client was closed, and the message sent again was answered as a duplicate;
   - both were back before the subscribing connection had subscribed again: the publish reached
     a Redis in which the pod was not subscribed, so its own subscribers never got it.
     So a pod takes messages only while all three are ready and the subscribing one answered a
     `PING` sent after its `ready` (Redis answers a connection in order, and ioredis sends its
     subscriptions again at `ready`). While the link is down `sendCommand` of the store and of
     the publishing connection rejects with `MqttUnavailableError`; `PING` passes for the health
     check, which is `DOWN` until the link is up. ioredis replaces `sendCommand` the same way in
     its monitor mode. The cost: a pod whose subscribing connection alone drops closes its
     publishers for that time, where it silently lost their messages for its own subscribers
     before. The other way, turning `autoResubscribe` off and subscribing again from a list of
     our own, would have copied what ioredis already keeps.
2. **A QoS 2 message whose publish failed is not a duplicate (`Qos2Repair` of
   `@leyyo/mqtt-aedes`, mqtt-t361, mqtt-t362).** The link closes the window of an outage's end,
   not the one between Aedes's two steps (store, then publish) when Redis goes away right there.
   `AedesProvider` wraps `publish` of its Aedes: when the publish of a client's QoS 2 message
   fails, the stored copy is removed (`incomingDelPacket`); when that fails too the message is
   remembered in the process (at most 10000, the oldest dropped; `prd.6.1`) and
   `incomingGetPacket` answers "not stored" for it once, so Aedes stores and publishes it when
   it comes again. It holds for every persistence, also one passed through `.aedes(...)`. Not
   covered: a client that comes back on another pod after both failed. Publishing before storing
   was the other way; it turns the loss into a duplicate, and Aedes chose its order against that.
3. **Nothing goes to a client before its CONNACK (`ConnackHold` of `@leyyo/mqtt-aedes`,
   mqtt-t360).** Seen in `mqtt-t328` as raw bytes: PUBLISH, then CONNACK, then the same PUBLISH
   from the queue; MQTT.js never told the client connected, so the test ran into its limit. Aedes
   restores the subscriptions of a persistent session before the CONNACK and writes to a client
   that still connects (`write` checks `connecting || connected`), so a message published during
   the connect (here: a publish of another client that was still on its way to Redis) goes out
   first, against MQTT-3.2.0-1. With a store on a server the window is several round trips long.
   `AedesProvider` wraps `deliver0` and `deliverQoS` of every client it hands to Aedes and holds
   their calls until `connackSent` of the broker, or the end of the stream. A message that is
   both queued for the session and forwarded during the connect still arrives twice (QoS 1, at
   least once): Aedes's behaviour, not changed.
4. **The tests wait on what the broker tells, not on a time or on another packet.** Two beliefs
   of the tests were wrong. A PUBACK does not say the publish is done (Aedes sends it first), and
   neither does the answer to a later packet: `nextBatch` of Aedes runs on every `readable` of
   the socket and lowers its counter, so packets that arrive in separate chunks are handled side
   by side (`mqtt-t317` read the queued packet before it was written; `mqtt-t328` connected the
   device while the publish was on its way). Now: `publish` of the pod (after the message is
   queued for the sessions away and handed to Redis), `clientReady` (after the read of a
   session's queue), `clientDisconnect`, the `message` event of the receiving client without a
   limit of its own (the limit of the test ends it), and the line of the link for "Redis is back".
   The retained message of `mqtt-t316` and `mqtt-t319` waits on `publish` too. No limit was
   raised and no assertion loosened.
5. **Verified.** `workspaces/aedes-redis/test/aedes-redis.test.ts` on `ly-redis`, in a loop with
   40 `yes` processes next to the other agents' load (1-minute load 40 to 230): 6 of 12 runs
   failed before; after, 20 of 20 passed with the 40 processes and 20 of 20 without them. Each new
   test fails without its fix
   (`mqtt-t359` without the guard of the link, `mqtt-t360` to `mqtt-t362` without the hold and the
   repair).

## 2026-12-23: the clustered broker: no durable store of Leyyo's, not ready without Redis, Sentinel refused (mqtt-324)

Decided by the user, 2026-12-23, on the three points the entries above left "to confirm". They
replace decision 8's open question of the first entry (mqtt-5), and decisions 1 (non-critical) and
5 (Sentinel neither refused nor verified) of the second (mqtt-324).

1. **No durable persistence of Leyyo's own beside Redis** (the user). Redis is the one store of
   `.cluster(...)`. Nothing is built on a document or SQL connection; a fleet that must keep its
   sessions over a Redis restart takes a Redis that persists, a persistence of its own through
   `.aedes({ persistence, mq })`, or a broker of its own. The README says so; no code.
2. **A broker that lost Redis makes the pod not ready** (the user). Since mqtt-358 a pod without
   its three Redis connections refuses its publishers and closes every connect, so traffic sent
   to it only fails. The check `mqtt-broker-<name>` of a broker clustered on Redis is therefore
   critical: the readiness report is `DOWN`, `/infra/ready` answers 503, and the pod is `UP`
   again by itself when the link is back. How it is built (the agent's, within the user's
   decision):
   - `MqttBrokerProvider.isHealthCritical` (false by default) is what `MqttBrokerHost` registers
     the check with; `AedesProvider` answers true only with a cluster whose store has
     `isCritical` (`AedesCluster`, optional), and `AedesRedis` has it. One check, not a second
     one for the store: the details stay where they were, and a clustered broker that does not
     listen is not ready either (its start has failed by then anyway).
   - Not an option of `AedesRedis`: the user decided the behaviour, and a pod kept ready without
     Redis serves nobody. A store of another package says for itself (`isCritical`).
   - Liveness is untouched: `/infra/live` of `@leyyo/app-infra` asks no check, so the pod is not
     restarted; a restart does not bring Redis back and would drop the open connections.
   - The broker of one pod (no cluster) depends on nothing and stays non-critical, as do the
     checks of the MQTT connections (`mqtt-<name>`).
   - The costs, said in the README: readiness is the pod's, so the other endpoints of the
     service get no traffic either; all pods share the Redis, so the Service has no endpoint
     during the outage; an open connection is not closed by the broker, and whether it survives
     is up to what stands in front of the pods.
3. **Sentinel is refused until it has been run** (the user). `sentinels` in `.native(...)` of
   the cache connection (the connection is `standalone` for the cache, so the topology check did
   not see it) fails the start with `leyyo.mqtt.aedes-redis.topology`, `topology: 'sentinel'`,
   the reason in `hint` and what to use in `fix`, before a connection opens. The agent's: the
   key of the Redis Cluster and the proxy is used, with the topology in its params, because it
   is the same mistake (a topology the broker does not run on) and `err.2.3` keeps one key per
   mistake; an empty `sentinels` list is refused too, since ioredis takes it as Sentinel. The
   refusal of a Redis Cluster has no option that lets it through, so Sentinel has none either
   (the org's "allowed with a stated reason" was weighed: the user asked for the form Cluster
   has). The cache connection itself still runs on Sentinel as a cache. To lift it: a Sentinel
   entry in the catalog of leyyo/docker-compose, and the outage tests run over a failover.
4. **Verified.** mqtt-t365 (base), mqtt-t366 (Aedes), mqtt-t367 and mqtt-t368 (unit, no server),
   mqtt-t369 on `ly-redis` through the proxy that cuts Redis: the critical check a host
   registered answers `UP`, `DOWN` while Redis is away, `UP` when it is back. Not run: a real
   readiness probe of `@leyyo/app-infra` in Kubernetes (the check's criticality and its answers
   are asserted on the recording backend of `@leyyo/core/testing`).

## 2026-12-23: a connection attached after the host's bootstrap hook joins as it is attached (record-39)

The agent's own decisions, the messaging sibling of decision 28 of leyyo/broker-mono's
`docs/design.md`, after the same fix in the record, SQL, cache, document and search hosts. Before,
a connection attached after `MqttHost.connect` (its bootstrap hook) was never known to
`connections`, had no health check, never opened when eager, and an `@MqttSubscriber` or
`@MqttPublisher` class that named it stopped the start with `leyyo.mqtt.not-found` at that hook,
so attaching in an application's own hook needed `before: [MqttHost]`.

1. **The watch.** The pool tells the host of every attach through its own watch
   (`mqtts.$leyyo.watch`, `createAttachWatch` of `@leyyo/core`; watched from the moment the host
   took its list until its shutdown hook, and forgotten by `mqtts.$testReset()`). In the attach itself the host registers
   the connection with `connections` (not eager yet, since its config is not read) and its health
   check, so its first publish opens it (`ensureOpen`, one shared open) whichever hook uses it
   first.
2. **The rest in the background**, one microtask later (`_joinLate`), after the code that attached
   it: the config read, `mqttSubscribers.prepareLate(name)`, `connections.start` (a subscriber or
   `eager` opens it), `mqttPublishers.declare(container, name)`. The order is the one of
   bootstrap: the subscribers first, since they decide the open, and they are registered on the
   connection before it opens, so a message the server sends at once finds its handler.
3. **A persistent session still opens at serve.** A late connection that keeps a persistent
   session and has a subscriber is added to the connections `serve` opens, as one attached in
   time (common-1774): its server sends the queue as soon as it opens, and the start's checks
   have not passed yet (mqtt-t343). Held-back subscribers on one are refused the same way
   (`leyyo.mqtt.persistent-held-back`).
4. **`connectLate`**, a hook of `ready` and of `verify` (after every ready hook), waits for them
   and throws the first failure: a `ConfigLoadError`, the connection's own error of a failed open
   or a refused declaration (`leyyo.core.messaging.not-allowed`, `inbound-on-outbound`,
   `request-inbound`). The host has no method that runs the whole start outside a lifecycle
   (`connect` is its bootstrap hook), so a caller by hand runs `connect()`, `connectLate()` and
   `serve()`; without `connectLate`, `mqttSubscribers.mount` still refuses a subscriber left
   without a connection. After `verify` nothing waits: a failure is logged as an error
   (`An MQTT connection attached after the start failed`).
5. **Subscribers are compiled once, globally; only their assignment to a connection is per
   connection.** `mqttSubscribers.prepare` still compiles every subscriber class of the container
   at bootstrap (filters, duplicate checks, lazy records). What moved is the last step: a compiled
   subscriber whose connection is not attached is kept (`mqttSubscribers.unattached()`) instead of
   refused, and `prepareLate(mqtt)` runs that step (the user of the connection, inbound or held
   back, the request-scope check, the registration on the connection) when the connection comes;
   the serve hook's `mount` subscribes it with the others. `mqttPublishers.declare` takes a
   connection name the same way, and the host declares connection by connection.
6. **Only a name is waited for.** `mqtts.nameOf(ref, container)` gives the name a subscriber or a
   publisher names without reading the pool for a name; a DI token or a connection given itself
   is still read at bootstrap (`mqtts.of`), with its errors there. A token whose value comes late
   would need the container to say "not yet" apart from "never"; not done.
7. **A connection that never comes still stops the start**, with the same `leyyo.mqtt.not-found`:
   `connectLate` at `verify` asks the pool for every name in `mqttSubscribers.unattached()` and
   `mqttPublishers.connections(container)`, and `mqttSubscribers.mount` refuses to subscribe
   anything while one is left. What changed is the stage: `verify` instead of `bootstrap`, so a
   ready hook runs before the refusal. Keeping the refusal at bootstrap would have made a late
   connection with decorated subscribers impossible, which is the case this item is about.
8. **The limit.** After `verify` no prepared subscriber is left, so a connection attached while
   the application runs joins without `@MqttSubscriber` or `@MqttPublisher` classes (it is opened,
   checked and closed; `subscribe` and `publish` work on it). Starting decorated subscribers for
   it would need the start to pass with subscribers that may never get a connection, which hides
   a typo in a connection name; not done. A lazy subscriber declared after the start stays
   refused (`leyyo.mqtt.lazy-after-start`).
9. **Shutdown.** The watch ends, every attached connection closes, late ones included, and
   `mqttSubscribers.stop()` forgets the subscribers; one attached after it is not opened.
10. **The broker of the process joins the same way** (`MqttBrokerHost`; the agent's own
    decisions, replacing "not covered" of the same day). It had the same trap: a broker attached
    after the host's bootstrap hook never listened and got no `mqtt-broker-<name>` check. The
    earlier text said the provider pool of `@leyyo/core` tells nobody of an attach; that was
    wrong. `provider.defineArea` takes `onAttach` (the core's log areas use it), called once per
    attach after the provider is in the pool, and the installed `@leyyo/core` 2.0.266 has it, so
    nothing waits for a new core version and no feature check is written. What stays true:
    overriding `MqttBrokerSetup.attach()` is refused by the attach guard
    (`leyyo.core.pool.attach-from-package`), and the provider's constructor is too early.
    - **The watch.** The area's `onAttach` tells `mqttBrokerAttachWatch`
      (`src/broker.ts`, internal, a `createAttachWatch` of `@leyyo/core` as the pool's is; watched
      from the host's bootstrap hook until its shutdown hook, forgotten by `testResets`). The area holds
      one broker, so the watch is told only when none was attached in time: one listen, either by
      `start` or by `_startLate`, never both (mqtt-t350).
    - **`_startLate`** runs in the attach: the health check is registered and `listen()` is
      called at once, not a microtask later as a connection's `_joinLate` is, since nothing of the
      broker is read after `.attach()` and the connections must be able to see the listen.
    - **`connectLate`** (`ready`, `verify`) waits for it and throws the broker's own error; the
      same hooks of `MqttHost` now say `after: [MqttBrokerHost]`, so the broker's error is the
      one the start reports when a connection to it failed too (mqtt-t347). After `verify` a
      failure is logged as an error.
    - **The order with the connections.** The watch keeps the listen of a late broker while it
      goes on, and `MqttHost` opens every connection through `_open`, which waits for it to end,
      failed or not, before `connect()`; without such a listen it calls `connect()` at once, as
      before. So a late broker listens before a connection opens when it was attached before the
      connection's open began: before the connection, or after it in the same synchronous turn
      (a late connection's open begins one microtask after its attach), and for a first publish
      made while the listen goes on (mqtt-t348, mqtt-t349). Not guaranteed: a connection whose
      open was already going on when the broker was attached. A connection to another server
      waits too; the wait is as long as the broker's listen, and it was the bootstrap order
      already (`MqttHost.connect` runs after `MqttBrokerHost.start`).
    - **Shutdown** ends the watch, waits for a listen still going on (a close in the middle of a
      listen would leave the port to whichever ends last) and closes the broker.
    - **A hook that throws.** `_startLate` throws nothing itself (the listen's error goes to
      `connectLate` or the log). Should `onAttach` ever throw, the core fails the attach and
      keeps the provider in the pool, so the shutdown hook still closes it (common-t2057).
    - **Not verified on a real broker:** the tests use a fake provider; `AedesProvider` has no
      code of its own for this and its `listen()` is the one `start` calls.
11. **The shared helper** of `@leyyo/core` that record-39 names came the same day; see the next
    section.

## 2026-12-23: both hosts use the attach watch of `@leyyo/core` (record-39)

The agent's own decisions. `@leyyo/core` 2.0.269 has the one helper (`createAttachWatch`), so the
two copies of this repository are gone (`src/attach-watch.ts`, `src/broker-attach-watch.ts`), with
the `_late` / `_isStarting` fields and the drain loops of both hosts; `@leyyo/mqtt` needs
`@leyyo/core` `^2.0.269`.

1. **`MqttHost`** watches the pool's own watch (`mqtts.$leyyo.watch`): `connect` does `begin()` and
   `watch(...)`, `_startLate` hands the join to `late(...)` with the same log message, `connectLate`
   is `settle(...)`, `close` unwatches. The pool tells its watch itself, and `mqtts.$testReset()`
   puts it back, so the pool's `onAdd` line and its `$testReset` override went.
2. **`MqttBrokerHost`** watches `mqttBrokerAttachWatch`, now a `createAttachWatch` made next to
   the area (`src/broker.ts`, reset key `leyyo.mqtt.broker-attach-watch` as before). The listen of
   a late broker is the watch's late work: `listening(promise)` became `late(promise, report)`,
   and `pending()` is the helper's, which `_open` of `MqttHost` and the shutdown still wait for.
   `pending()` now covers every late listen that has not ended, not only the last one noted; the
   area holds one broker, so it is the same listen.
3. **A defect fixed with it (mqtt-t353).** `connectLate` at `verify` drained the late work and
   then ran its check of the named connections, which reads the pool; the read attaches a setup
   left without `.attach()`, whose join was collected after the drain and never waited for, so
   its wrong config or failed open was silent and the start passed. Now the check runs between
   two `settle` calls: what it attaches is waited for and fails the start, and a failed check
   still ends the start (the late work is waited for, its error not thrown over the first).
4. **What differs from the copies:** a second `watch(...)` adds a listener instead of replacing
   the one before, so both hosts watch with a field (the same function counts once, however often
   a host starts); two host instances without a shutdown or a test reset between them would both
   be told.

## 2026-12-23: the endpoints are read again for a hook attached late

The agent's own decisions. `@leyyo/core` 2.0.271 keeps no endpoint while no hook would take it
(leyyo/common-mono `docs/hooks.md`, section 7.1), and reads an area again through
`messagingHookTool.registerSource` when a hook comes; `@leyyo/mqtt` needs `@leyyo/core`
`^2.0.271`.

1. **The source** is registered by the pool (`src/pool.ts`) for `mqttHooks` and reads
   `$leyyo.endpoints()` of every attached connection (`mqtts.$leyyo.attached()`, which attaches
   no leftover setup): the endpoints of its subscribers, running and paused, as they were given
   to `declared`, and its declared writers. Without a hook it is never read (mqtt-t372).
2. **Declared writers.** The base kept none: `declare` only told the hooks. No second list was
   added: the map of writer markers now holds `{ marker, reported, isDeclared }` per target, and
   `declare` marks the writer of its topic there, with what it was declared as (its policy).
3. **A closed connection** gives nothing (`_mqttIsClosed`, set by `close`, cleared by the next
   open; mqtt-t373); opened again it gives its declared writers again, as a broker does
   (mqtt-t374). The map is not cleared at a close.
4. **Not read:** a connection never attached to the pool, and the embedded broker
   (`MqttBrokerHost`), which reports no endpoint.

Tested on real servers too (2026-12-24, common-2069): the case is part of `mqttSuite` (mqtt-t379),
so MQTT.js and aws-crt run it on Mosquitto, and MQTT.js on Aedes. A hook of one connection only,
attached late, is mqtt-t380.

## 2026-12-24: the clustered broker on Redis Sentinel, and two losses it brought to light (mqtt-324)

Every point is decided by proposal (2026-12-24), none by the user yet. It replaces point 3 of
"no durable store of Leyyo's, not ready without Redis, Sentinel refused": Sentinel was refused
until it had been run, and it has been run now on `ly-redis-sentinel` of leyyo/docker-compose
(a primary, a replica, three sentinels).

1. **Sentinel is allowed; a Redis Cluster and a proxy stay refused**, for their reasons of
   2026-12-23. What is still refused is a Sentinel setup the broker cannot run on
   (`leyyo.mqtt.aedes-redis.sentinel-options`): no addresses, no name (ioredis throws a native
   error for both, which came out as a 503), or the role of a replica.
2. **`failoverDetector` is always on for the three connections.** Measured: after
   `SENTINEL FAILOVER` the old primary stayed a writable primary for 11 seconds, and ioredis
   without the detector stays on it until the sentinels cut its clients. Without it mqtt-t375
   fails. `sentinelCommandTimeout` takes the command timeout when it is not set: ioredis has
   none, and a sentinel that accepts and never answers held a connect for good (tried with a
   socket that answers nothing: connected after 0.5 s with the timeout, never without).
3. **One link means one server (`RedisLink`).** Each connection finds the primary on its own, so
   they can end up on two servers that both call themselves the primary. The run ids of
   `INFO server` are compared before the link is up; when they differ all three connect again.
   The addresses were the other way: a name that resolves to two addresses would look like two
   servers for good. Not asked without Sentinel.
4. **A failover loses acknowledged writes, and the README says how many.** Redis replicates
   asynchronously. Three runs each: ordered, up to a second of messages (also QoS 2 for a session
   that is away); killed and frozen, no acknowledged QoS 2 message. `WAIT` was weighed and not
   built: a round trip to a replica per write, and no guarantee. `min-replicas-to-write` is a
   setting of the servers; measured, it saved the QoS 2 messages of an ordered failover at the
   cost of 11 seconds of refused publishers with one replica.
5. **A SUBSCRIBE with several filters of a persistent session was never answered
   (`SubscriptionGuard`, mqtt-t377).** Found on a single Redis too. Aedes asks the persistence once per
   filter, each time with all filters; the persistence keeps one waiter per client and first
   filter, so the second ask replaced the waiter of the first, which never ended. Asks with the
   same list are one now, the changes of a client run one after the other, and a change on its way
   ends with the link (it waited without a limit for a message a lost Redis never gave back).
6. **A connected subscriber lost QoS 1 and 2 messages with nothing failing (`DuplicateWindow` of
   `@leyyo/mqtt-aedes`, mqtt-t378).** Found by the same measurement, without any failover: 0 to 22
   of about 170 messages. Aedes drops what is not above the highest number it delivered to a
   client, and the numbers of several publishers do not arrive in order when each waits for its
   writes to the store. Each client has a window of its last 64 messages instead; four runs after
   it lost none. The other way, one publish at a time per pod, would cost the throughput.
7. **A connection left without an error is told too.** A failover closes the connections cleanly,
   so "lost, reconnecting" (logged at an `error`) was silent; it is logged at `reconnecting` as
   well.
8. **Not run:** more than one replica, sentinels on machines of their own, a partition that leaves
   some pods on the old primary, TLS to the sentinels.
9. **Since `@leyyo/cache-ioredis` 2.0.31** the cache connection checks the addresses and the name
   itself and sets `sentinelCommandTimeout`; the broker keeps only the check of `role` and turns
   the detector on whatever the connection says, since a pod without it loses messages.

## 2026-12-24: a message the server closes the connection on

1. **The defect.** The size check of `@leyyo/mqtt-js` measured the payload, a server counts the
   whole packet; on MQTT 3.1.1 nothing was checked. MQTT.js keeps a QoS 1 or 2 message until it is
   acknowledged and sends it first after every reconnect, so one message over the limit closed the
   connection again and again, and nothing else got through.
2. **The size.** The whole packet is measured, against the smaller of the server's limit (MQTT 5)
   and `maxPacketBytes`. It has no default: the limits of servers differ, and a guess would refuse
   messages that go through today.
3. **Giving up.** After five connections in a row that the server accepted and closed on the same
   stored message, it leaves the store with an error log. MQTT.js sends stored messages one at a
   time, so the message is known for certain. The rule covers a refused topic too (Aedes closes the
   connection for it).
4. **Not done:** taking a message out of the store when its caller's `callTimeoutMs` ends. In an
   outage it still goes out after the reconnect, as before.

## 2026-12-25: messages acknowledged and lost, and an open that could not be given up

1. **QoS 1 is acknowledged after its publish (`Qos1Repair` of `@leyyo/mqtt-aedes`).** Aedes writes
   the PUBACK and publishes after it; with Redis away 20 of 20 acknowledged messages were lost. The
   publish now runs as the last step of the authorization, the only step before the PUBACK. This
   replaces "Aedes's order, not changed here" of 2026-12-23. Cutting the connections while the link
   is down was the other way; it leaves the messages already read, and closes idle clients.
   What the publish delivers to the publisher itself waits for the PUBACK (`OwnHold`): MQTT.js
   reads one packet after another, so its own handler came before the PUBACK and a slow one was a
   false timeout. The publish ends for Aedes only when the client's own messages are written
   (mqtt-t399), so the hold keeps Aedes's back-pressure; in a cluster it adds one Aedes lacks, since
   `mqemitter-redis` never waits for a delivery (mqtt-t401). That holds for QoS 1 publishes only.
   Giving up a message the server closes on takes two minutes besides the five
   closes (`KEEP_SUSPECT_MS` of `@leyyo/mqtt-js`), since the broker now closes on a good message
   while its Redis is away. aws-crt has no such rule: it keeps a message until it is acknowledged.
2. **A message for no subscriber is told, not refused.** Left without an acknowledgement it would
   stay in the session and hold the receive window. MQTT cannot list a session's subscriptions,
   so the old filters are named by hand in `retiredFilters`; unsubscribing on a resumed session
   without knowing them is not possible.
3. **The whole packet is measured in every driver** (`publishBytesOf`, moved from `@leyyo/mqtt-js`
   to `@leyyo/mqtt`). aws-crt refuses such a packet itself, so nothing looped there; the error was
   the wrong one.
4. **`connect` takes the signal of a shared open.** Without it a hanging driver held every later
   call until `callTimeoutMs`.
5. **The calls a handler makes follow a second signal (`callSignal`), the owner's decision.** The
   time limit cuts them, a stop never does, so a deploy does not cut a payment in flight. The
   handler's own `signal` aborts at a stop too, so it could not be the one.
