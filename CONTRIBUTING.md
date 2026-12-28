# Contributing

Leyyo monorepo of MQTT (the leyyo `mon` rules). The base package `@leyyo/mqtt` lives in
`workspaces/base`; every other package is `@leyyo/mqtt-{role}` in `workspaces/{role}`. The root
`workspaces` field lists them in build order. The developer tools (version, commit, publish,
banner) come from the global leyyo CLI (`npm i -g @leyyo/cli-runner`); nothing a CI runs needs it.
`workspaces.md` lists the packages planned.

## MQTT, pub/sub or broker

MQTT connects services and devices through a broker: QoS 0, 1 and 2, retained messages, last
wills, persistent sessions and shared subscriptions (`$share/<group>/...`). It sits between
leyyo/pubsub-mono (at most once, nothing kept) and leyyo/broker-mono (consumer groups, retries,
dead letters, history). Use it where devices or other MQTT clients take part; signals between our
own services go through pub/sub, work that must not be lost through a broker.

## Clients and the broker

- MQTT client connections are data sources (the leyyo `dsr` rule), not providers (`prv.6.1`): a
  driver `Mqtt{Driver}` extends `MqttBase`, its setup `MqttSetup` (`.configure(...)` required,
  `.native(...)` optional, `.attach()`, and `$leyyo.build()` for a package that owns its
  connection); its config `Mqtt{Driver}Config` (`MQTT_{DRIVER}_*`, FQN token
  `MQTT_{DRIVER}_CONFIG`) is on demand. `.attach()` adds the connection to the pool
  (`mqtts.get(name)`, `main` by default), and `MqttHost` opens and closes them with the
  lifecycle. Options are resolved (`resolved()`) by `MqttHost` at bootstrap, for every connection,
  and by the open, never in a constructor; `connect()` resolves them before it maps errors, so a config error stays one. A
  driver is per client library, never per broker: Mosquitto, EMQX, HiveMQ and the rest speak the
  same protocol.
- A connection attached after the host's bootstrap hook (record-39): the pool tells its watch
  (`mqtts.$leyyo.watch`, `createAttachWatch` of `@leyyo/core`), the host registers it with `connections` and its
  health check at once and runs the rest of bootstrap for it in the background (`_joinLate`:
  config, `mqttSubscribers.prepareLate`, `connections.start` or, for a persistent session with
  subscribers, the open at serve, `mqttPublishers.declare(container, name)`); `connectLate`
  (`ready`, `verify`) waits for it and refuses the subscribers and publishers whose connection is
  still missing (`docs/decisions.md`, 2026-12-23, record-39). Drivers need no code for it. The
  broker of the process joins the same way: `onAttach` of its area (`provider.defineArea`) tells
  `mqttBrokerAttachWatch` (`src/broker.ts`, a watch of the same helper), `MqttBrokerHost` registers its check and
  starts its one listen in the attach, its `connectLate` (`ready`, `verify`, before `MqttHost`'s)
  fails the start with the broker's error, and every open of a connection waits for a late listen
  still going on (`_open` of `MqttHost`).
- The options every driver shares (`MqttOptions`: `prefix`) are fields of every driver's options
  and config. `MqttMemory` of `@leyyo/mqtt/testing` takes options only (`dsr.6.1`); its
  `static defaultEager` is `true` (`false` on `MqttBase`), so it opens at bootstrap when neither
  `eager` nor `MQTT_EAGER` says otherwise.
- A broker running inside the process is a provider of the `mqtt-broker` area
  (`MqttBrokerProvider`, defined in the base), not a data source: it runs in the process. `MqttBrokerHost` starts it at bootstrap, before
  the connections open, and closes it at shutdown, after them, and registers its
  health check `mqtt-broker-<name>`, which asks `checkHealth()` of the provider: it listens, and
  what it depends on answers (the store of `.cluster(...)`, through `check` of
  `AedesClusterParts`; `AedesRedis` asks its three Redis connections). The check is non-critical
  unless the provider answers `isHealthCritical` (`AedesProvider` with a cluster whose store has
  `isCritical`, which `AedesRedis` has: a pod without its Redis is not ready; user, 2026-12-23).

## Dependencies

- `@leyyo/core` comes from the registry (leyyo/common-mono publishes it). It is a peer dependency
  of every package, and a dev dependency for its own tests.
- `@leyyo/mqtt` is a peer dependency of every other package, linked with `"*"` as a dev
  dependency.
- The library of a package is installed by that package only. A client driver loads it with
  `await import(...)` when its connection opens (types with `import type`), so importing the driver
  loads no library, and re-exports it from its `/sdk` entry (`@leyyo/mqtt-js/sdk`,
  `@leyyo/mqtt-aws/sdk`), never from its main entry. The broker (`@leyyo/mqtt-aedes`) is inbound,
  always listens at start, and re-exports Aedes from its main entry.
- `@leyyo/mqtt-aedes-redis` builds on `@leyyo/mqtt-aedes` (its `AedesCluster` contract, a peer) and
  on a `CacheIoredis` of leyyo/cache-mono (`@leyyo/cache`, `@leyyo/cache-ioredis`, peers from the
  registry), as the BullMQ driver of leyyo/queue-mono does: the Redis connection, its TLS policy
  and its password have one place. Its store and its publishing connection run without ioredis's
  offline queue and send nothing again after a reconnect; only the subscribing one queues
  (`docs/decisions.md`, 2026-12-23, mqtt-324). The three are one link (`RedisLink`): while one is
  away or the subscribing one has not subscribed again, the other two refuse their commands
  (mqtt-358). It loads its two libraries when the broker starts. The broker
  without `.cluster(...)` depends on none of it (`docs/decisions.md`, 2026-12-23).
- A connection opens at start only when a subscriber uses it or it is eager (`dsr.3.8`): `eager`
  and `listeners` of the options, `MQTT_{DRIVER}_EAGER` / `_LISTENERS`, and the area's
  `MQTT_EAGER` / `MQTT_LISTENERS` (`MqttConfig`), which win; any other connection opens on its
  first publish. The contract suite runs on the memory server, which opens at start by default
  (`static defaultEager`).
- There is no `mqtt-contracts` and no `mqtt-types`.
- Inside this repository packages resolve to their source through the `@leyyo/mqtt-mono`
  condition (tsconfig `customConditions`, Vitest `resolve.conditions`), in builds to `dist/`.

## Code

The code rules of leyyo/common-mono's `CONTRIBUTING.md` apply here as they are: English, JSDoc on
every export, `.ts` extensions in relative imports, `import type`, full strictness, no `any`,
standard TC39 decorators, `@leyyo/core` imported first.

- Topics are MQTT topics, separated by `/`, not by dots (the leyyo `nam.2` rules, an exception to `nam.9.1`): the first
  segment is the domain in kebab-case (`devices/42/telemetry`), the others may hold ids. `+`
  stands for one segment and `#` for the rest, only in filters. Topics never carry a version
  (`dataVersion` travels as a user property).
- The `prefix` of a connection is a first segment on the wire only; handlers never see it.
- The fields of a client's config class that say where and as whom it connects (URLs, endpoints,
  ports, the client id, the auth and its files, credentials, the protocol version, the clean
  session, the proxy, the prefix) are `@Sealed()` (`dsr.9.1`): they never change while running;
  only keep-alive, timeouts, the reconnect period and the baggage trust stay open. Each client's
  `setup.test.ts` lists its sealed fields.
- A shared subscription is a `group` option, never a `$share/...` filter written by hand.
- A lazy subscriber (`mqttSubscribers.lazy(entry, options)`, broker-309) is declared through
  `lazyHost` of `@leyyo/core` (`handler/lazy-host.ts`), as `listeners.lazy` of the broker is: its
  filters make one subscription each at bootstrap with the declared options (a decorated class and
  a `@Lazy()` record have one per `@OnTopic` method, the same when each method names one filter),
  the class loads on the first message (dispatched by the filter that matched), and a failed load
  is a failed handler (logged, the message acknowledged). An `@MqttSubscriber` class stays eager.
  A `@Lazy() @MqttSubscriber` class (common-1475) keeps its declaration on the class: `prepare`
  subscribes it from its record (`lazyRecords.of('mqtt-subscriber')`,
  `{ options, methods: [{ member, args }] }`, the arguments of `@OnTopic` as written, which
  `OnTopic` keeps with `lazyRecords.keepArgs`) through the same path, one subscription per
  `@OnTopic` method with its own options as a decorated class has, and compares the loaded class
  with it (`lazyRecords.verify` of `lazyRecords.hostDataOf`); a message of a recorded filter the
  class no longer handles fails (`lazy-filters-mismatch`). One loaded at start is mounted eagerly
  and compared there; a record that `mqttSubscribers.lazy` declares too stops the start.
- On MQTT 5 every subscription has a subscription identifier, and a message goes only to the
  subscriptions the server names in it (servers send overlapping subscriptions a copy each, or one
  copy naming them all). On MQTT 3.1.1 it goes to every subscription whose filter matches. The
  identifier is the FNV-1a hash of the subscriber's wire filters (sorted, with the prefix and the
  `$share` part) in 1..268435455, the next free one on a collision (mqtt-235, 2026-12-02), so it
  survives a deploy; a message whose identifier names no subscriber that matches it goes by the
  filters. A driver's own private members never take the base's names (`_namedIdsOf`,
  `_subscriptionIdOf`): TypeScript's `private` shares one name space at runtime.
- A connection with held-back subscribers (`listeners: false`) and a persistent session
  (`hasPersistentSession()` of the driver: MQTT.js `clean: false`, aws-crt's rejoining
  `sessionBehavior`) stops the start with `leyyo.mqtt.persistent-held-back` (mqtt-236).
- `messaging.destination` is the filter that matched (`devices/+/telemetry`), like the route of
  an HTTP call; the topic itself is in `mqttCall.topic`, marked `pii`, since it may name a device.
  Metrics use the filter.
- Headers (the correlation id, the data version, own ones) travel as MQTT 5 user properties. A
  connection on MQTT 3.1.1 (`hasProperties` false) sends none; own headers are refused there.
- The deadline of a message (server-441) is the base's: `_wire` writes the `deadline` option of a
  publish as the `deadline` user property (`callDeadline.toMessage` of `@leyyo/core`, a reserved
  header) and `_handle` reads it before the handler (`_expire`, `callDeadline.fromMessage`); a
  message past it is acknowledged without its handler, warned about and counted `expired`. On
  MQTT 5 `_wire` also gives the message `expirySeconds` (the time left, rounded up to whole
  seconds, at least 1), which a driver sends as the Message Expiry Interval of its PUBLISH and
  does nothing else for (`docs/decisions.md`, 2026-12-19 and 2026-12-23).
- A received QoS 1 or 2 message is acknowledged once every subscriber of it handled it, also when
  one failed (the failure is logged); the broker sends it again only when the process stopped
  before.
- A handler may publish and subscribe on its own connection without waiting for its own message
  (`[n.1.8]` of `mqttSuite`). MQTT.js holds the next packet until the running one is
  acknowledged and has no manual acknowledgement, so `MqttJs` resolves such calls once MQTT.js
  took them (the outgoing store for QoS 1 and 2) and logs a later refusal; aws-crt acknowledges
  through its handle and reads on meanwhile.
- A handler may stop its own subscription (`[n.1.9]` of `mqttSuite`): `stop()` knows from an
  `AsyncLocalStorage` of the base which message's handler calls it and then does not wait for that
  subscriber's chain, which holds the calling handler; until 2026-11-16 it waited for itself until
  `handlerTimeoutMs` and the grace, the handler was aborted and the message counted as failed. A
  stop from anywhere else (another handler, a callback the handler left behind) still waits.
  `drain()` and `close()` from a handler skip that handler's own subscriber the same way
  (`[n.4.1]`, last in the suite since it closes the suite's connection).
  A `close()` from a handler also begins the driver's end of the client without waiting for it
  (MQTT.js ends only after the packet in hand, so after that handler).
- `@MqttSubscriber` / `@OnTopic` and `@MqttPublisher` / `@PublishTopic` are stereotypes
  (`mqtt-subscriber`, `mqtt-publisher`), the MQTT side of the pub/sub's `@Subscriber` and
  `@Publisher`.
- `MqttHost` registers a non-critical health check per connection (`mqtt-<name>`) through
  `healthChecks` of `@leyyo/core`, and `mqttMetrics` creates its metrics through `metricFactory` at
  their first use (`inf.8`); `@leyyo/app-infra` plugs into these contracts when the application
  imports it. The package never depends on it or imports it, not even in its tests: they plug
  `testTool.infra()` of `@leyyo/core/testing` (`infra: true` of the contract suite).
- The base sends the hooks of `mqtts.hook(...)` (`docs/hooks.md` of leyyo/common-mono): `connect()`
  calls `sourceHookTool.opened` after a successful open and `close()` calls `sourceHookTool.closed`,
  with the settings and the `.native(...)` the base keeps; drivers, the memory one included, only
  forward a connection's own hooks (below). The hook set is `mqttHooks` in `src/hooks.ts`, not exported;
  `mqtts.$testReset()` forgets the hooks too.
- Endpoints for a hook attached late (2026-12-23): `src/pool.ts` registers the area's source
  (`messagingHookTool.registerSource(mqttHooks, ...)`), which reads `$leyyo.endpoints()` of the
  attached connections: the endpoints of the living subscribers (`_running` and `_paused`) and
  of the writers `declare` marked in the writers map. A new place that calls
  `messagingHookTool.declared` must be readable there too, with the same input. Drivers need no
  code for it.
- A connection's own hooks: `.hook(...)` of `MqttSetup` collects them into a `HookSet` made for the
  connection, which the factory gets as its fourth argument and the driver passes on to
  `MqttBase`'s constructor after the library (`undefined` without one), as it passes `.native(...)`.
  The base gives it as `own` to `sourceHookTool.opened` and `closed`; `mqtts.hook(...)` takes
  `HookAddOptions` (`override`). A new driver forwards `hooks` the same way. The broker
  providers (`@leyyo/mqtt-aedes`) are not data sources and have no `.hook(...)`.
- Every package registers itself with `packageGuard` in `src/leyyo/guard.ts`, the first import of its
  `index.ts`.

## Rules shared by the messaging areas

broker, pubsub, queue and mqtt follow the same rules (decided 2026-11-16, audit wave 4); a change
to one of them is made in all four:

- Grace of a timed-out handler or job: 5 % of its timeout, at least 1 s, when not given
  (`handlerGraceMs`, queue's `jobGraceMs`). 10 % would push the broker's defaults (4 tries of 60 s)
  past Kafka's poll interval of 300 s.
- Time limit of a call (`dsr.10.3`): `callTimeoutMs`, 120000 by default, `0` turns it off, a tuning
  field of every driver's config (`MQTT_{DRIVER}_CALL_TIMEOUT_MS`). The base runs every call of a
  driver within it (`bounded`); past it the call fails with `MqttTimeoutError` (504), which never
  marks the connection down (a ping past it is `MqttUnavailableError`), and a subscription the
  server takes later is unsubscribed.
- Fencing (2026-11-16): a driver whose server lends a message or a job for a while (a visibility,
  a lock, an ack deadline, a claim) and that cannot keep it (no extension worked for the lease
  less one interval, or the library says the lease is gone) aborts the `leaseLost` signal of the
  wire message; the base aborts the handler's signal with that reason, stops waiting like at the
  timeout and fails the try back without retrying it here, so it never runs next to the consumer
  that has it now. SQS (broker and queue), NATS `working()`, RabbitMQ (the channel of the
  message closed), BullMQ (`lockRenewalFailed`, or no `locksRenewed` in time) and the pg-boss
  claim do it; GCP, Service Bus and Kafka keep their leases inside the library; pub/sub and MQTT
  lend nothing.
- A close gives the driver's close of the connection `callTimeoutMs` too: past it the close is
  given up with one warning, so a half-open socket never holds the shutdown. A call a driver makes
  on its own, outside the base (a receive, a delete or a visibility change of an SQS loop), gets
  the same limit through its library's abort signal; a library without one is bounded by the base.
- Health check (`inf.8.2`, `inf.3.4`): `ping` asks the server one cheap question (`sendPing`, here
  an UNSUBSCRIBE of a filter nobody has) that changes no state; a driver whose server has none only
  checks the connection, and the README says so. The host probes a connection known to be down
  with `isConnected ? ping() : connect()`. Past the ping the check looks at the readers of the pod
  (2026-11-26, broker and queue; 2026-12-16, pubsub and mqtt): a reader that should take messages
  and does not (its loop ended by itself, a resume failed, its subscription was lost and not
  restored) makes the check `DOWN` with the readers in its details, so the service turns
  `DEGRADED`; a paused one is not down. What waits for a reader (the lag) is read only where the
  driver asks it in one cheap call, at the check, and set on a gauge; never a failure of the
  check. pubsub and mqtt check their readers without a lag: they have no backlog to read. Here
  `MqttBase.subscribers()` lists them; a subscriber the server refused when a new session
  subscribed every one again (`resubscribe`) is down until a try in the background subscribes it.
- Pause and resume of readers: a reader is registered before it starts, so a pause or a close
  that comes while it starts reaches it; a resume that fails is logged, the reader stays paused
  and is tried again in the background with the waits of `@leyyo/util-retry` (1 s doubled up to
  30 s, ±20 %) until the server takes it, a pause holds it, it stops or the connection closes
  (2026-11-18), and the other readers still resume.
- A running handler on a stop, a close and a pause (2026-11-24): a stop of a reader (its
  `stop()`) or a close of the connection aborts the signal of every running handler of it with the
  area's 503 error, so a shutdown is as short as the handlers allow; the handler that asked for it
  (it stops its own reader or closes its own connection) keeps its signal and ends by itself. What
  follows is the area's own:
  - queue: `QueueWorkerStoppedError`; the stop waits for each handler at most `jobGraceMs`. One
    that ended by then answers as it ended; one still running fails its try, which is tried again
    while tries are left. A pause aborts nothing.
  - broker: `BrokerUnavailableError` (`op: 'stop'`), also on a pause, which stops the consumer. The
    try is not tried again in the process and never goes to the dead letters: it fails back to the
    driver and comes again. The stop waits for a handler that ignores its signal up to its timeout.
    The messages not begun are given back at once: the rest of a batch (SQS, Service Bus), a
    message waiting for a slot (NATS `nak`), the messages queued behind the one in hand (Pub/Sub
    `nack`).
  - pubsub: `PubsubUnavailableError` (`op: 'stop'`), for the running handler and those of the
    messages held. A failure then is counted `dropped`, not logged as failed; the message is gone
    (at most once). The stop waits at most `stopTimeoutMs`. A pause aborts nothing.
  - mqtt: `MqttUnavailableError` (`op: 'stop'`), for the running handler and those of the messages
    held. A failure then is counted `dropped`, not logged as failed. After a stop the message is
    acknowledged; after a close it is not, so the server sends it again to the next session. A
    handler that ignores its signal is waited for up to its time limit. A pause aborts nothing.
- Errors of the library: Unavailable (503, marks the connection down), Quota (429), Timeout (504),
  a refused message or filter (413, 403), and `MqttAuthenticationError` (500, refused credentials
  or grants, never marks the connection down), per driver.
- Backlogs are bounded (`prd.6.1`): `maxPending` (1000) messages per subscriber here; past it a
  message is dropped and acknowledged, with a warning and the result `dropped`.
- Isolated workers (common-1463, decided 2026-11-28): inside an isolated worker of `@leyyo/core`
  (`isolated.isWorker`) the producers open no connection of their own. broker `publish`, queue
  `add` / `addFlow`, pubsub `publish` and mqtt `publish` (and the `@Publish`, `@Enqueue`, `@Emit`,
  `@PublishTopic` methods) go to the main thread through `isolated.relay` of `@leyyo/core`
  (`src/relay.ts`: `leyyo.{area}.publish`, queue `leyyo.queue.add`) with the call's context; the
  main thread publishes on its connection of the same name and answers the result or the error,
  revived by FQN. JSON data crosses as the JSON that would be sent. The host registers the main
  thread's side at bootstrap and removes it at shutdown; in a worker the host does nothing (no
  connection, no listener, worker, subscriber or embedded broker). The cost is measured by
  `workspaces/base/bench/relay.bench.ts` of each area (`npm run bench`, tst.3; Apple M3 Max, Node.js 26.12.1, 2026-12-16; the
  worker's start taken off): a relayed call takes about 27 to 43 µs awaited one by one and about
  22 to 30 µs when many go at once, against about 1.3 to 3.6 µs on the main thread; each base
  README gives its area's numbers.
- Connection scope (sql-22, 2026-11-28): `connectionScope` of the options (`{Area}ConnectionScope`,
  `process` or `request`), given in code only; `connectionScopes` of the driver says which it runs,
  and the base refuses another at attach (options in code) or at the config read
  (`leyyo.{area}.unsupported-scope`). Every driver runs `process` only. With `request` the base
  refuses `eager` (the option, the driver's key or `MQTT_EAGER`; `leyyo.mqtt.eager-request`) and, at
  start, a reader that pulls from the connection (`leyyo.mqtt.request-inbound`), as a reader lives
  past any request; a direct `subscribe` throws the same error. Under `request` the driver's default
  eagerness is ignored: the connection never opens at start. A driver built on another area's connection compares
  `connectionScope: 'process'` as no value in `shareOf`, so naming the default on one side still
  shares.
- Readers of an optional connection that was down (common-1590, 2026-12-02): the listeners,
  workers and subscribers that wait for it are mounted by the restore of the connection
  (`ConnectionSpec.restore` of `@leyyo/core`), which the core runs each time the connection is back
  and again with backoff while it fails, whatever the error; `mountWaiting` keeps a reader that
  fails and throws the first error, drops one only on a developer error, and the health check is
  `DOWN` (`waiting`, `connection: 'restoring'`) until all are mounted. The host's probe only asks
  the server (`connections.probe`).
- Waits between tries come from `@leyyo/util-retry`, never a local copy (`prd.5.4`). MQTT.js and
  aws-crt reconnect on their own; the base tries again, in the background, a subscription the
  server refused after a new session (`resubscribe`), until it is taken or the connection closes.

## Tests

- Vitest; tests live in each package's `test/` folder as `*.test.ts`, named by their id
  (`[mqtt-t12] ...`, numbers from `commands/next-id.cjs` of leyyo/common-mono).
- `describe`/`test` are imported from `vitest` (never `it`); assertions use `node:assert`
  (`import { strict as assert } from 'node:assert'`), and `testMatch` of `@leyyo/core/testing`
  where it has no form (`same`, `like`, `error`, `anyOf`, `text`, `someOf`). Never Vitest's
  `expect`; ESLint asks for `test` and for an assertion in every test.
- Every driver runs the shared suite of `@leyyo/mqtt-testing` (`mqttSuite`). The MQTT.js driver
  runs it against an Aedes broker in the test process (MQTT 3.1.1) always; the MQTT.js and AWS
  drivers run it against a real server on MQTT 5 when their own keys are set (`dsr.7.1`) and skip
  it otherwise. Their values are in the "Env" blocks of the leyyo catalog
  (`test-containers/README.md` of leyyo/docker-compose):
  | Keys                                                                                                                                         | Local container     |
  | -------------------------------------------------------------------------------------------------------------------------------------------- | ------------------- |
  | `MQTT_JS_URL`, `MQTT_JS_USERNAME`, `MQTT_JS_PASSWORD`                                                                                        | `ly-mosquitto`      |
  | `MQTT_AWS_ENDPOINT`, `_PORT`, `_AUTH` (`none`), `_USERNAME`, `_PASSWORD`                                                                     | `ly-mosquitto`      |
  | `CACHE_IOREDIS_URL` (`@leyyo/mqtt-aedes-redis`: two pods on one Redis)                                                                       | `ly-redis`          |
  | `CACHE_IOREDIS_SENTINEL_URL`, `CACHE_IOREDIS_SENTINELS`, `CACHE_IOREDIS_SENTINEL_NAME` (the same package over a failover; one run at a time) | `ly-redis-sentinel` |
- The topics of a run start with a prefix of its own, so a shared server is fine.
- A test of the broker waits on what the broker tells, never on a fixed time and never on the
  answer to another packet (the agent's decision, mqtt-358, 2026-12-23; `docs/decisions.md`):
  `publish` of Aedes for "the publish is done" (a PUBACK comes first, and Aedes handles the
  packets of a client side by side), `clientReady` for "the connect is done", `clientDisconnect`,
  the `message` event of the receiving client for a delivery (only the test's own limit ends it),
  and the line `the Redis connections of the MQTT broker are all back; it takes messages again`
  for "Redis is back" (the per-connection lines come earlier). The helpers are in
  `workspaces/aedes-redis/test/aedes-redis.test.ts` (`published`, `ready`, `received`,
  `Outage.back`). `vi.waitFor` stays only for a count of log lines.
- A suite gated on a real server says what it runs against, first in its `describe`:
  `vitestKit.useRealRun({ package, target, kind })` of `@leyyo/test/vitest`. A full run with the
  server keys set and `LEYYO_REAL_RUNS=1` (`LEYYO_REAL_RUNS=1 npm test`) records it in
  `docs/real-runs.json`; never with a filter (`-t`, one file), which would be recorded as the run
  of the package.
- The contract of every data source area (pool, setup, host, attach guard, optional connections,
  closed and dropped connections, health checks, hooks, metrics) runs from `dataSourceContractSuite` of `@leyyo/test/vitest` in
  `workspaces/base/test/contract.test.ts`, through the memory connection; the guard tests of
  every package are `guardSuite(...)`. Waits, recording transports and the keys of a server suite
  come from `testTool` of `@leyyo/core/testing`.
- Every driver has a `config` describe: the main name reads `MQTT_{DRIVER}_*`, another name
  `MQTT_{DRIVER}_<NAME>_*`, and the aliases (`config.load({ sources: [testTool.source({...})] })`,
  `$leyyo.options()`). Never `vi.stubEnv` with `envSource()`: it reads the whole process
  environment, so the server keys of the machine (`MQTT_AWS_PORT`, `MQTT_AWS_AUTH`) change the
  result of a unit test (mqtt-352, 2026-12-23). Only the suites gated on a real server read the
  environment.

## Before committing

`npm run check` must pass. Packages version on their own: every commit raises the version of each
package it changes and leaves the others as they are. Stage the files (`git add`), then
`leyyo commit "<message>"` raises the build number of the changed packages when needed
(`leyyo bump minor -w <workspace>` and the like for a bigger step). The pre-commit hook
(`leyyo guard`) refuses a commit that leaves a changed package at its version in `HEAD` or moves the
version of a package that did not change.
