# Use cases

The reasons behind features, written down when they were decided, so the examples, the tutorials
and the getting-started guide (Phase 6 of leyyo/common-mono's `todo.md`) can tell the story behind
each API. One section per feature: the situation, what NestJS does, what Leyyo offers, what it
brings and why it is shaped this way. The dated decisions are in `decisions.md`.

## Acknowledged once the handler ran

**Situation.** Devices send telemetry with QoS 1. A service writes each reading to a database. If
the pod dies between receiving a message and writing it, the reading must come again; with an
early acknowledgement it is gone.

**In NestJS.** The MQTT transport of `@nestjs/microservices` runs on MQTT.js, which acknowledges a
QoS 1 message on its own when it hands it out; the transport does not wait for an async handler to
end. Acknowledging after the work means replacing MQTT.js's message handling by hand.

**What Leyyo offers.** Every received message is acknowledged once its handlers ran, also when one
failed (logged), on MQTT.js and on aws-crt alike.

```ts
@MqttSubscriber({ mqtt: 'devices' })
export class TelemetrySubscriber {
  @OnTopic('devices/+/telemetry', { group: 'telemetry-writer' })
  @Input(TelemetryDto)
  async received(data: TelemetryDto, ctx: HandlerContext): Promise<void> {
    const { topic } = ctx.get(MQTT_MESSAGE);
    await readings.insert(topic, data);
  }
}
```

**What it brings.**

- At least once for real: a crash before the write means the server sends the message again.
- A message that comes while a connection closes is not acknowledged, so the next session gets it.
  A close aborts the signals of the running handlers (`MqttUnavailableError`, `op: 'stop'`); a
  message whose handler fails then is not acknowledged either and comes again in the next session.
  A plain `close()` waits for the running handlers, each up to its own time limit. Under the
  application's shutdown the wait is bounded by the shutdown budget; past it the unfinished and
  queued deliveries are redelivered according to their QoS and session settings. Handlers should
  honour the abort signal.
- Messages of one subscription are handled one after the other, in order.

**Why it is shaped this way.** A failed handler is still acknowledged: MQTT has no negative
acknowledgement and no dead letter, and a message that is never acknowledged would block the
session. Work that needs retries and a DLQ goes through a broker (leyyo/broker-mono).

**mqtt-u10** mqtt-t155, mqtt-t76

**mqtt-e173** mqtt-t108, mqtt-t109, mqtt-t126, mqtt-t127, mqtt-t172, mqtt-t193

**mqtt-d174** mqtt-t80, mqtt-t81

## Persistent sessions survive a deploy

**Situation.** A gateway service subscribes with a persistent session (`clean: false`), so the
server queues messages while the service is away. A rolling deploy must not throw that queue away.

**In NestJS.** Closing the microservice ends the MQTT.js client; whether the subscriptions survive
depends on how the team wrote the close.

**What Leyyo offers.** At shutdown `MqttHost` closes the connections first, without unsubscribing.
The server keeps the subscriptions of a persistent session and queues their messages for the next
session. On MQTT 5 the session lives on after the connection closes only for its session expiry,
which `MqttJs` sends with every persistent session: `sessionExpirySeconds`, one day by default.

```ts
MqttJs.create('devices')
  .configure({ url: 'mqtts://broker:8883', clientId: 'gateway', clean: false })
  .attach();
```

**What it brings.**

- Nothing published during a deploy is lost for a persistent session, as long as the service is
  back within the session expiry (one day by default on MQTT 5) and the server's queue limits hold.
- A reconnect into a new session subscribes every subscriber again (aws-crt does not do it on its
  own); an open during a reconnect ends the old client first, so there is never a second client
  with the same client id.

**mqtt-u11** mqtt-t137, mqtt-t36

**mqtt-e175** mqtt-t139, mqtt-t140, mqtt-t37, mqtt-t148

## A broker inside the process

**Situation.** A small installation (a factory floor, an edge box, a demo) has a handful of
devices and one service. Running Mosquitto or EMQX next to it is another server to install and
secure. Integration tests also need a broker without Docker.

**In NestJS.** Nest has no broker; a team embeds Aedes by hand and starts and stops it in its own
lifecycle code, making sure it starts before the MQTT transport connects.

**What Leyyo offers.** `@leyyo/mqtt-aedes`: `AedesProvider`, the provider of the `mqtt-broker`
area. `MqttBrokerHost` starts it at bootstrap before the connections open and closes it after them; a
broker attached later (a bootstrap hook of the application that reads where to listen first)
listens as it is attached, before a connection attached with it opens (mqtt-t346 … mqtt-t351).

```ts
AedesProvider.create()
  .aedes({ authenticate, authorizePublish, authorizeSubscribe })
  .broker({ port: 1883 })
  .attach();
```

**What it brings.**

- One process for the broker and the service; the service's own connections point at it.
- Safe by default: it listens on `127.0.0.1`; on another host it refuses to start without
  `authenticate` (`leyyo.mqtt.unauthenticated-broker`), unless `isAnonymousAllowed` says it is
  local development.
- Client errors are logged without the client id, which names a device.
- In a task of `leyyo run` it still listens (decided 2026-11-12), so a task that publishes to it
  works, while no subscriber is subscribed.

**Why it is shaped this way.** The broker is a provider, not a data source (decided 2026-11-08):
it is something the process serves, not something it connects to, so it keeps its own setup and
has no connection hooks.

**mqtt-u12** mqtt-t28, mqtt-t29, mqtt-t73, mqtt-t346, mqtt-t347, mqtt-t348, mqtt-t349, mqtt-t350, mqtt-t351

**mqtt-e176** mqtt-t32, mqtt-t34, mqtt-t35, mqtt-t71, mqtt-t75, mqtt-t90

**mqtt-d177** mqtt-t30, mqtt-t72

## AWS IoT Core with X.509, SigV4 and custom authorizers (acc, todo [1])

**Situation.** Devices live in AWS IoT Core. A service in EKS must connect with the pod's IAM role,
another one with a certificate, and both should look like any other MQTT connection to the code.

**In NestJS.** The MQTT transport speaks plain MQTT.js; X.509 works through its TLS options, but
SigV4 over WebSocket, custom authorizers and PKCS#11 need the AWS IoT Device SDK, wired by hand
outside the transport.

**What Leyyo offers.** `@leyyo/mqtt-aws`: `MqttAws` on the MQTT 5 client of aws-crt, with `auth`
`x509`, `sigv4` (the default AWS credentials chain, IRSA included) or `none` with the transport
given in `.native(...)`.

```ts
// MQTT_AWS_ENDPOINT, MQTT_AWS_CLIENT_ID and, for X.509, MQTT_AWS_CERT_PATH + MQTT_AWS_KEY_PATH
MqttAws.configure(MQTT_AWS_CONFIG);
MqttAws.named('things').configure({ endpoint, clientId, credentialsProvider });
```

**What it brings.**

- The same subscribers, publishers, metrics and hooks as on any other server.
- A refused policy is a `MqttPublishRefusedError` or `MqttSubscriptionRefusedError` with the reason
  code; a quota a `MqttQuotaError` (429) that does not mark the connection down.
- `maxPending` is the backpressure aws-crt lacks: it delivers every message at once.

**Status.** Built and run with the shared suite against Mosquitto (`MQTT_AWS_AUTH=none`); X.509,
SigV4 and custom authorizers are not yet tried on an AWS account (todo [1], `acc`). Azure Event
Grid's MQTT broker works through `@leyyo/mqtt-js` today; a package of its own, `@leyyo/mqtt-azure`,
is planned for when a need comes (todo [2]).

**mqtt-u13** mqtt-t43, mqtt-t45

**mqtt-e178** mqtt-t46, mqtt-t52, mqtt-t54

**mqtt-d179** mqtt-t40, mqtt-t44, mqtt-t47

## Messages from devices are not trusted

**Situation.** An MQTT message often comes from a device, not from a service of the platform. A
compromised device could set any header, and its topic names it (`devices/AB12/telemetry`), which
can be personal data.

**In NestJS.** The transport treats every message the same; what enters the request context and
what is logged is left to the team.

**What Leyyo offers.** Handlers run in a context of kind `mqtt` inside an `event` context, so their
writes follow the field rules like those of an HTTP call. The received baggage enters the context
only from trusted publishers: the transport's own setting wins (`isBaggageTrusted`,
`MQTT_JS_IS_BAGGAGE_TRUSTED`); without one `PROPAGATION_TRUSTED_KINDS` of `@leyyo/core` decides
for the `mqtt` kind (none by default). The topic is marked
as personal data in `mqttCall`.

**What it brings.**

- A device cannot set a tenant or a user for the service through a user property.
- Endpoint reports never carry a received topic; metrics label the filter
  (`devices/+/telemetry`) or the publisher's template, never a filled topic, so label values stay
  bounded and no device id leaks into Prometheus.
- A payload the format cannot read, or a bad `data-version`, is dropped and counted as `invalid`
  before the handler.

**mqtt-u14** mqtt-t115, mqtt-t123, mqtt-t83

**mqtt-e180** mqtt-t114, mqtt-t116, mqtt-t117, mqtt-t122, mqtt-t105, mqtt-t161

## Topic templates for publishers

**Situation.** A service sends commands to `devices/{deviceId}/commands`. Building the topic by
string concatenation spreads the shape over the code, and reporting or counting by the concrete
topic would create one series per device.

**In NestJS.** `ClientProxy.emit(topic, data)` takes a finished string; the template exists only in
the developer's head.

**What Leyyo offers.** `@PublishTopic` takes the template; the call gives the params.
`mqttTopic.fill` does the same for a direct `publish`, whose `template` labels it.

```ts
@MqttPublisher({ mqtt: 'devices' })
export class CommandPublisher {
  @PublishTopic('devices/{deviceId}/commands', { qos: 1 })
  @Input(CommandDto)
  send(data: CommandDto, options: PublishTopicOptions): Promise<void> {
    return publishedTopic(data, options); // options.params = { deviceId }
  }
}
```

**What it brings.**

- The topic shape is written once, next to the publisher, and validated with `@Input`.
- Metrics and endpoint reports use the template; a direct publish without one is `(direct)`.
- A `prefix` (`MQTT_JS_PREFIX`) adds a first segment on the wire only, so environments can share a
  server and the handlers never see it.

**mqtt-u15** mqtt-t84, mqtt-t147, mqtt-t106

**mqtt-e181** mqtt-t146, mqtt-t105

**mqtt-d182** mqtt-t86, mqtt-t82, mqtt-t88, mqtt-t159

## Correlation id and data version as MQTT 5 user properties

**Situation.** A command published by one service is handled by another; their logs must share a
correlation id. When the payload changes, old and new pods run side by side.

**In NestJS.** `MqttRecordBuilder` can set MQTT 5 user properties per message, so the means exist;
filling the correlation id and a version, and reading them back into the context, is left to the
team.

**What Leyyo offers.** On MQTT 5, every publish writes the correlation id, the data version, own
headers and the propagated context fields (the W3C `baggage`) as user properties; the subscriber's
context takes them back.

```ts
await devices.publish('devices/AB12/commands', { data: { action: 'reboot' }, qos: 1 });
```

**What it brings.**

- Joined logs without code; the version travels outside the topic name.
- On MQTT 5, overlapping filters get a message once each, through subscription identifiers.
- On MQTT 3.1.1 (`protocolVersion: 4`) nothing travels and own headers are refused, so a team
  learns at once that its server cannot carry them.

**mqtt-u16** mqtt-t76, mqtt-t112, mqtt-t111

**mqtt-e183** mqtt-t107, mqtt-t116

**mqtt-d184** mqtt-t113

## A time limit for every handler, and a bounded backlog

**Situation.** MQTT.js handles the messages of a connection one at a time. One hung handler holds
every other subscriber of the connection, and even the keepalive answers behind it; a flood of
devices fills the memory.

**In NestJS.** Handlers have no time limit or abort signal, and nothing bounds the backlog.

**What Leyyo offers.** `handlerTimeoutMs` (60000 by default): when it passes, the handler's signal
aborts, the subscriber waits `handlerGraceMs` (5 % of the timeout, at least 1 s), counts the
message as failed and acknowledges it. A stop of a subscription aborts the signals of its
handlers with `MqttUnavailableError` (`op: 'stop'`), the one running and those of the messages it
holds, so it does not wait out the time limit; their messages are acknowledged and counted as
`dropped`. A pause of the hub aborts nothing. A subscriber holds at most `maxPending` messages
(1000 by default); past it a message is dropped and acknowledged, counted as `dropped`.

**What it brings.**

- A hung handler never stalls the client.
- A stop is as short as the handlers allow; one that ignores its signal is still waited for up to
  its time limit.
- A flood degrades into counted drops instead of a crashed pod.
- The same grace rule holds in broker, queue, pub/sub and MQTT (decided 2026-11-16).
- `callTimeoutMs` (120000 by default) bounds every call, the close included, so a half-open socket
  never holds the shutdown.

**mqtt-u17** mqtt-t120, mqtt-t124, mqtt-t125, mqtt-t192

**mqtt-e185** mqtt-t128, mqtt-t92, mqtt-t94, mqtt-t98, mqtt-t194

**mqtt-d186** mqtt-t121, mqtt-t97

## A message with a deadline

**Situation.** A service sends an `unlock` command to a door when a visitor is let in. The device
is behind a persistent session; when it was away for ten minutes, the command still arrives and the
door opens for nobody. The same holds between services: a subscriber busy with a backlog handles a
"recompute this quote" message long after the quote stopped mattering.

**In NestJS.** The MQTT transport has no deadline for a message. A team can set the MQTT 5 message
expiry through `MqttRecordBuilder`, which the broker enforces only for messages it still holds, or
writes a time into the payload and checks it in every handler.

**What Leyyo offers.** `deadline` of a publish, a `Date` or epoch milliseconds, written as the
`deadline` user property (ISO 8601 in UTC). A subscriber that receives the message after it does
not run the handler: the message is acknowledged, logged as a warning and counted as `expired`. A
message in time gives its handler the time left as the deadline of its call, so the calls it makes
send it on. The publish also sets the MQTT 5 Message Expiry Interval from the time left (whole
seconds, rounded up), so the broker itself drops the command it still holds for a device that is
away.

```ts
await doors.publish('doors/D7/commands', {
  data: { action: 'unlock' },
  deadline: Date.now() + 30_000,
});

// in the subscriber
const leftMs = callDeadline.remainingMs; // at most 30 000
```

**What it brings.**

- A stale command or job is never run, without a check in every handler.
- The deadline is the message's own: it is never taken from the request that published it, so a
  message outlives its publisher's call unless the publisher says otherwise.
- The work a handler starts (HTTP, gRPC) ends with the message's deadline.
- On MQTT 3.1.1 a deadline is refused at the publish, so nobody relies on one that cannot travel.
- The same option and the same `Deadline` header as in queue (`@leyyo/queue`), read by
  `callDeadline` of `@leyyo/core`.
- Two checks from one option: the broker's expiry saves the delivery of what it still holds, the
  subscriber's check is exact and covers what already left the broker (`decisions.md`,
  2026-12-23).

**mqtt-u299** mqtt-t291, mqtt-t296, mqtt-t302, mqtt-t306, mqtt-t307

**mqtt-e300** mqtt-t292, mqtt-t294, mqtt-t295, mqtt-t297, mqtt-t298, mqtt-t303, mqtt-t304, mqtt-t305

**mqtt-d301** mqtt-t293

## Optional connections

**Situation.** A service reports to an MQTT dashboard on the side. When that broker is down at
start, the service should still start.

**In NestJS.** A microservice that cannot connect fails the start; making it optional is code by
hand.

**What Leyyo offers.** `.optional()` where the connection is defined.

```ts
MqttJs.named('devices').configure(MQTT_JS_CONFIG).optional();
```

**What it brings.**

- The start goes on; the connection is tried again in the background, its publishes fail at once
  with `MqttUnavailableError`, its subscribers subscribe once it is back.
- The ready report shows `required: false` and lists its `@MqttSubscriber` and `@MqttPublisher`
  classes in `usedBy`.
- Only an unavailable server marks it down; a quota or a timeout fails that call only.

**mqtt-u18** mqtt-t89

**mqtt-e187** mqtt-t91, mqtt-t93, mqtt-t96, mqtt-t169, mqtt-t171

## Pausing subscribers from the hub, on every pod

**Situation.** The database behind the telemetry writer is in maintenance. The operator wants the
writer to stop on every pod for an hour, while other subscribers of the same connection go on.

**In NestJS.** There is no runtime control of MQTT handlers; a feature flag in the handler or a
redeploy.

**What Leyyo offers.** With `HUB_MESSAGING_COMMANDS=mqtt` (`@leyyo/app-hub`), subscribers take the
hub's `mqtt.pause-reader` and `mqtt.resume-reader`, named by `service`, `pod`, `source`, `target`
(the filter) and `group`.

**What it brings.**

- One command, every pod; a pod or a subscriber that starts later starts paused.
- A resume subscribes again with the same QoS, shared group and subscription identifier, and the
  server sends the retained messages again.
- Messages the server sent before it took the unsubscribe are kept (at most 1000) and handled
  first on the resume.

**Why it is shaped this way.** MQTT has no pause, so a pause unsubscribes: the server keeps nothing
for the filter meanwhile, even in a persistent session. In a shared group the other members still
get the messages; when every member is paused, they are lost.

**mqtt-u19** mqtt-t104

**mqtt-e188** mqtt-t138, mqtt-t141

**mqtt-e290** mqtt-t286, mqtt-t287, mqtt-t288, mqtt-t289 — the check also tells whether the subscribers of the pod still take messages; one the server refused after a new session, or whose resume was refused, turns the service DEGRADED until a try in the background subscribes it; a paused one does not

## Topic policies and endpoint reports

**Situation.** Many services and devices share one broker. Nobody knows who writes to
`devices/{deviceId}/commands`, and a new service starts sending commands it should not.

**In NestJS.** Topics are strings in decorators; no inventory, no check.

**What Leyyo offers.** Every place that takes a filter or a topic also takes its `MessagingPolicy`
(`@leyyo/core`), kept by its owner in its types package. Endpoints are reported through hooks
(`mqtt.endpoint-declared`, `mqtt.endpoint-observed`); `MqttHost` declares every `@PublishTopic` at
bootstrap.

```ts
const DeviceCommands: MessagingPolicy = {
  target: 'devices/{deviceId}/commands',
  owner: 'device-service',
  access: { writers: ['fleet-service'] },
};
await mqtt.publish(mqttTopic.fill(DeviceCommands.target, { deviceId }), {
  data,
  template: DeviceCommands,
});
```

**What it brings.**

- A subscriber, or a declared publisher, outside the policy fails at start
  (`leyyo.core.messaging.not-allowed`); a publish outside it goes, with one warning.
- A registry learns the real map of readers, writers, shared groups and QoS, by filter and
  template, never by a topic that names a device.

**mqtt-u20** mqtt-t102

**mqtt-d189** mqtt-t103

## Connection hooks, a memory server and the shared suite

**Situation.** A platform team wants to know which MQTT connections each service opens, without
seeing secrets; developers want tests without a broker.

**In NestJS.** Nothing reports transports; tests mock `ClientProxy`.

**What Leyyo offers.** `mqtts.hook(...)` sends `mqtt.opened` and `mqtt.closed` with the resolved
options, every `@Secret()` field as an HMAC-SHA256 digest. `MqttMemory` of `@leyyo/mqtt/testing` is
a server in memory (`{ hasProperties: false }` acts as MQTT 3.1.1), and `mqttSuite` (of `@leyyo/mqtt-testing`) is the
behaviour every driver passes, against Aedes in the test process and against Mosquitto on MQTT 5
when `MQTT_JS_URL` is set.

**What it brings.**

- An inventory of connections without leaking credentials.
- Fast tests on the real subscribe, ack and context code.
- MQTT.js and aws-crt behave the same, so switching servers keeps the behaviour.

**mqtt-u21** mqtt-t99, mqtt-t132, mqtt-t167

**mqtt-e190** mqtt-t100, mqtt-t101

## Connection fields a change while running cannot touch

**Situation.** The config of a running service changes. A new handler timeout should apply to the
next message; a new broker URL or client id must not swap the connection under the running
subscribers, and the URL, which may hold a password, should not stay readable in the environment.

**In NestJS.** The transport options are read once at bootstrap; a change needs a restart, and the
URL stays in `process.env` for any code to read.

**What Leyyo offers.** Each driver marks its connection fields `@Sealed` (the URL, the client id,
the endpoint, the certificates); a change while running never touches them, and the tuning fields
(timeouts, bounds) stay open. `MQTT_JS_URL` is a secret: it leaves the environment after the load.

**What it brings.**

- Timeouts and bounds are tuned without a deploy.
- A wrong value pushed while running cannot cut every pod off its broker.
- A password in the URL is not left behind for other code or a crash dump.

**mqtt-u22** mqtt-t168, mqtt-t160, mqtt-t51

## A connection opens when it is first used

**Situation.** An API service publishes a command to devices now and then; it subscribes to
nothing. Opening the MQTT connection at every start costs a connection per pod on the server, and a
broker that is down at that moment holds the start of a service that may not publish for hours.

**In NestJS.** A `ClientMqtt` (`ClientsModule`) connects on its first `emit` or `send` unless the
application calls `connect()` itself, usually in `onApplicationBootstrap`; the choice is made per
client in code, and a microservice that listens connects at start.

**What Leyyo offers.** A connection opens at bootstrap only when a subscriber uses it (a
`@MqttSubscriber` or a lazy one) or it is eager; any other opens on its first publish, concurrent
first calls sharing one open. The config is still read and checked at bootstrap.

```ts
MqttJs.named('commands').configure(MQTT_JS_CONFIG); // no subscriber: opens on its first publish
MqttJs.named('devices').configure({ url, eager: true }); // opens at bootstrap anyway
```

**What it brings.**

- No connection to the server from a pod that never publishes on it.
- A wrong key or URL still stops the start; only what the server alone can refuse (a password)
  shows on the first publish.
- Until it opens, the health check is `UP` with `{ connection: 'idle' }`.
- `MQTT_EAGER=true` opens every connection at bootstrap without a code change; `MQTT_EAGER=false`
  turns the `eager` of the setups off.
- The memory server of the tests (`MqttMemory`) opens at bootstrap, as it loads nothing: a test
  finds it open right after the start. `eager: false` or `MQTT_EAGER=false` leaves it for its
  first use, to test the lazy path.
- `connectionScope` (`process`, `request`) is in the options already, so a driver that opens a
  client per request on an edge runtime comes later without changing the API; the open on the first
  publish stays as it is. A connection of the `request` scope never opens at start (also the memory
  connection, which opens at start by default), a subscriber on one stops the start, and a direct
  `subscribe` on one throws.
- A connection attached inside a bootstrap hook (2026-12-23, record-39): a service that reads the
  address of a tenant's MQTT server from its own store attaches it in a bootstrap hook, after
  `MqttHost` ran. In NestJS a client registered after the module's `onApplicationBootstrap` is
  connected by hand. Here the host takes it in as it is attached: it is known to `connections`
  and has its health check at once, its config is read, the `@MqttSubscriber` and
  `@MqttPublisher` classes that name it are prepared and declared as for a connection attached in
  time (its subscribers open it at start and subscribe at serve; with a persistent session it
  opens at serve), and an eager one opens once. A wrong config, a failing open or a refused
  declaration stops the start with its own error (`MqttHost.connectLate`, at `ready` and
  `verify`); the shutdown closes it. `@OnBootstrap({ before: [MqttHost] })` is not needed (it
  works too). A connection attached while the application runs joins the same way, with a failure
  logged as an error (`An MQTT connection attached after the start failed`); it has no
  `@MqttSubscriber` class, since a subscriber or a publisher whose connection is still not
  attached at `verify` stops the start (`leyyo.mqtt.not-found`), as before. The broker of the
  process (`@leyyo/mqtt-aedes`) joins the same way when it is attached late: it listens in the
  attach, before a connection attached with it opens, and a failing listen stops the start
  (`MqttBrokerHost.connectLate`).

**Why it is shaped this way.** Whether a connection is needed at start follows from what is
mounted on it: a subscriber must take messages from the first second, a publisher only needs the
connection when it publishes. A subscriber on a driver that only publishes is a mistake of the
setup, so it stops the start (`leyyo.core.connections.inbound-on-outbound`).

**mqtt-u204** test-t150, test-t158, test-t151, mqtt-t200, mqtt-t207, mqtt-t208, mqtt-t209, mqtt-t336, mqtt-t337, mqtt-t338, mqtt-t339, mqtt-t340, mqtt-t341, mqtt-t342, mqtt-t343, mqtt-t344, mqtt-t345

**mqtt-d223** mqtt-t221 — `connectionScope: 'request'` on a driver that runs `process` only:
refused at attach, or at start when the options come from a config, never ignored.

**mqtt-e224** mqtt-t222 — A driver that lists `request` in its `connectionScopes` runs per
request, and a connection of that scope still opens on its first publish.

**mqtt-d225** mqtt-t222 — `eager` with `connectionScope: 'request'`: refused
(`leyyo.mqtt.eager-request`), the option at attach, its driver's key at start, or `MQTT_EAGER=true`
at start; never ignored.

**mqtt-d226** mqtt-t222 — A subscriber on a connection of the request scope: the start fails
(`leyyo.mqtt.request-inbound`), also for a subscriber that is held back or lazy.

**mqtt-d227** mqtt-t222 — A direct `subscribe` on a connection of the request scope: refused
(`leyyo.mqtt.request-inbound`).

**mqtt-e228** mqtt-t222 — A driver that opens at start by default (the memory driver) never opens
at start under the request scope.

## Web pods and worker pods from one image

**Situation.** One image runs as web pods that serve HTTP and publish commands, and as worker pods
that take the telemetry. The web pods must not subscribe: their CPU and memory are sized for
HTTP, and the telemetry should be handled only where the workers scale with it.

**In NestJS.** The application decides in `main.ts` whether to call `connectMicroservice` for the
MQTT transport, from a variable it reads itself; there is no per-connection switch.

**What Leyyo offers.** `listeners: false` on a connection, or `MQTT_LISTENERS=off` for every
connection of the pod, holds the subscribers back: they are compiled at bootstrap, logged once,
listed by `mqttSubscribers.held()` and in the health check, and subscribe on
`mqttSubscribers.start()`.

```ts
// worker pods leave MQTT_LISTENERS unset; web pods set MQTT_LISTENERS=off
await mqttSubscribers.start('devices'); // later, from a command or a hub message
```

**What it brings.**

- The same code and image for both roles; the deployment sets one variable.
- A held subscriber does not open its connection; a web pod that never publishes keeps it closed.
- The health check shows `held: ['TelemetrySubscriber']`, so an operator sees what waits, and it
  never makes the check `DOWN`.

**mqtt-u205** mqtt-t201

## The MQTT library loads only when a connection opens

**Situation.** A service imports `@leyyo/mqtt-aws` for a feature that runs in some deployments only.
aws-crt brings a native part; loading it in every process costs memory and start time for nothing.

**In NestJS.** The MQTT transport loads the `mqtt` package when the client or server is created,
whether or not it ever connects.

**What Leyyo offers.** The drivers load MQTT.js and aws-crt when the connection opens, not when the
package is imported. The libraries are re-exported only from the `/sdk` entries
(`import { mqttjs } from '@leyyo/mqtt-js/sdk'`, `import { awsCrt } from '@leyyo/mqtt-aws/sdk'`),
so importing a driver loads none.

**What it brings.**

- A process whose connection never opens never loads the library or its native part.
- Code that needs the library's types or builders imports them from `/sdk` and loads it knowingly.

**mqtt-u206** mqtt-t202, mqtt-t203

## A rarely used subscriber loaded on its first message

**Situation.** A fleet service subscribes to telemetry, status and a few rare topics. One of them,
the crash dump a device sends after a failure, is handled by a heavy class that pulls in a
symbolizer and a large firmware map. Every pod imports that class at start and keeps it in memory,
although a crash dump comes a few times a week, and a cold start pays its import every time.

**In NestJS.** A handler of the MQTT transport is a method of a controller found by the module
graph at start (`@MessagePattern`, `@EventPattern`), so its class and its imports load with the
module. `LazyModuleLoader` loads a module on demand, but only from code that calls it; the team
either keeps the class eager or writes a thin handler that loads the heavy module by hand.

**What Leyyo offers.** `mqttSubscribers.lazy('velo.devices.DiagnosticsSubscriber', { filters:
['devices/+/crash-dump'] })` declares the subscriber by the FQN of its class, an entry of a unit.
Each declared filter is subscribed at bootstrap with the declared options, one subscription per
filter as a decorated class has one per `@OnTopic` method, so a shared group has its member from
the start; the class is imported only when the first message comes, once, shared
by the messages that arrive together. An FQN that no unit lists stops the start. A load that fails
fails that message like a failing handler: it is logged and acknowledged, and the next message
loads again. The class declares nothing but `@MqttSubscriber()` and its `@OnTopic(filter)`
methods, and a class whose filters differ from the declared ones fails its messages with the
filters named.

```ts
export const devicesUnit = defineUnit('velo.devices.DevicesUnit', {
  entries: { 'velo.devices.DiagnosticsSubscriber': () => import('./diagnostics.subscriber.ts') },
});

mqttSubscribers.lazy('velo.devices.DiagnosticsSubscriber', {
  filters: ['devices/+/crash-dump'],
  group: 'diagnostics',
});
```

**What it brings.**

- A pod that never gets the message never loads the class; the cold start skips its import.
- No message is missed while the class is not loaded: the subscription runs from the start.
- A typo in the FQN fails the start, not the first message weeks later.

**Why it is shaped this way.** A failed load loses the message: MQTT has no retry and no dead
letter, and a message that is never acknowledged would block the session. Lazy suits a subscriber
whose messages are rare or heavy and may be lost while a deploy is broken; work that must not be
lost goes through a broker (leyyo/broker-mono), whose lazy listeners retry and dead-letter.

**mqtt-u213** mqtt-t210, mqtt-t211, mqtt-t212, mqtt-t229

## A lazy subscriber declared on its class

**Situation.** A diagnostics subscriber with a heavy class should load on its first message, but
its team keeps the filters, QoS and shared groups where they read them every day: on `@OnTopic` of
each method. Declaring them a second time with `mqttSubscribers.lazy` in a unit file means two
places to keep in step, and one QoS and group for all the filters of the class.

**In NestJS.** An MQTT handler (`@MessagePattern` or `@EventPattern` of the MQTT transport) is a
method of a controller loaded with its module; `LazyModuleLoader` loads a module only from code
that calls it.

**What Leyyo offers.** `@Lazy()` on an `@MqttSubscriber` class. `leyyo extract` reads the class and
writes its record (the options of `@MqttSubscriber`, and each `@OnTopic` method with its filters
and options) into `src/leyyo/gen/lazy.ts`, which `main.ts` imports first. At start each method is
subscribed from the record with its own options, as an eager class is, without importing the
file; the `@OnTopic` methods it inherits from classes of the package count as its own (an
override with `@OnTopic` replaces the base's). The class loads on its first message and is
compared with its record. A stale record is the
developer warning `leyyo.core.lazy.stale.record`, and a message of a recorded filter the class no
longer handles fails with the filter named instead of passing unhandled. With `LEYYO_LAZY=off`, or
a class imported early, the subscriber is mounted eagerly from its class. A class declared by both
a record and `mqttSubscribers.lazy`, or a record without a filter, stops the start.

```ts
@Fqn('velo.devices.DeviceSubscriber')
@Lazy()
@MqttSubscriber({ mqtt: 'devices' })
export class DeviceSubscriber {
  @OnTopic('devices/+/telemetry', { qos: 1, group: 'telemetry-writer' })
  async received(data: TelemetryDto): Promise<void> { ... }

  @OnTopic(['devices/+/status', 'gateways/+/status'])
  async status(data: StatusDto): Promise<void> { ... }
}
```

**What it brings.**

- One declaration, on the class, for an eager and a lazy subscriber alike, with a QoS and a group
  per method.
- The start still imports nothing of the class; its subscriptions and shared groups are there from
  the start.
- A forgotten `leyyo extract` shows as a warning and a failed message with the filter named.
- Tests load every lazy class at start with one variable.

**mqtt-u218** mqtt-t215, mqtt-t216

## A device message's span continues the publisher's trace

**Situation.** A gateway publishes meter readings over MQTT 5, and a service stores them. When a
reading fails to store, the tracing backend should show the service's work in the gateway's trace,
and the failure line should carry the trace id. Spans named after each meter's topic would make as
many span names as meters.

**In NestJS.** Nest has no tracing of its own. The OpenTelemetry instrumentations patch a client
library, and an MQTT message carries the trace only when the team writes the trace context into a
user property and reads it back in every handler.

**What Leyyo offers.** With `@leyyo/app-otel` imported, `publish` writes `traceparent` as an MQTT 5
user property from the active span, and every message a subscriber handles runs in a span
`process <filter>` (`process meters/+/reading`), named after the subscription's filter, that
continues that trace. The subscriber method's span is its child, and the lines written after the
handler carry the trace ids. The span ends with `messaging.system` (`mqtt`),
`messaging.destination.name` (the filter) and the shared group, never the topic, which is marked
personal data. An MQTT 3.1.1 message carries no trace context and starts a trace of its own.

**What it brings.**

- A device's message and the service's handling of it in one trace, with no code in subscribers.
- Few span names however many devices publish.
- The failure line of a subscriber leads to its trace.
- Without a tracer nothing is started.

**mqtt-u217** mqtt-t214

## Broker over WebSocket (planned, todo [3])

**Situation.** Browsers and devices behind HTTP proxies cannot open raw TCP to port 1883.

**In NestJS.** Nest has no broker; Aedes over `ws` is wired by hand.

**What Leyyo plans.** The in-process broker of `@leyyo/mqtt-aedes` listens on WebSocket too, through
`ws`, on a port of its own or on the `http-server`. Today it listens on TCP only.

**What it would bring.** One broker for devices on TCP and browsers on WebSocket, in the same
process and lifecycle.

**mqtt-u23**

## Several pods of the broker on Redis

**Situation.** The in-process broker keeps subscriptions, retained messages and sessions in memory,
so it works on one pod only: a second pod behind the same address would not know the subscribers
of the first, and a deploy would drop every session.

**In NestJS.** Nothing; Aedes's Redis persistence and emitter are wired by hand, with a Redis
connection of their own next to the application's.

**What Leyyo offers.** `@leyyo/mqtt-aedes-redis`: `.cluster(AedesRedis.create({ cache }))` on the
setup of the broker. The state of Aedes lives in Redis and a publish reaches the clients of the
other pods. The Redis is the one of a `CacheIoredis` connection.

```ts
CacheIoredis.create('mqtt').configure(CACHE_IOREDIS_CONFIG).attach();

AedesProvider.create()
  .aedes({ authenticate, authorizePublish, authorizeSubscribe })
  .cluster(AedesRedis.create({ cache: 'mqtt', packetTtlSeconds: 86_400 }))
  .broker({ port: 1883, host: '0.0.0.0' })
  .attach();
```

**What it brings.**

- The broker scales out with the service, on the Redis it already runs: QoS 0, 1 and 2 cross the
  pods, a retained message stored through one pod is given by another, and a client id that
  connects to a second pod is closed on the first.
- A deploy keeps the persistent sessions: a device that was away finds its queued commands on
  whichever pod it reaches, and the will of a device that drops off one pod reaches the
  subscribers of the others.
- One Redis config: the URL, the TLS policy and the password are the cache connection's.
- Opt-in: the broker without `.cluster(...)` is the single-pod broker of before, and installs
  neither library.

**Why it is shaped this way.** The two libraries of the Aedes project are taken instead of a
persistence of our own: they hold the QoS 2 state, where a mistake is a duplicate or a lost
message. They run on ioredis, so the connection is a `CacheIoredis` (as BullMQ's is), not the
node-redis of `@leyyo/cache-redis`; the broker makes three connections of its own from it, because
a subscribing connection takes no other command (`decisions.md`, 2026-12-23). Aedes has no shared
subscriptions, on one pod or several: clustering shares the broker's state, not the work of its
subscribers.

**mqtt-u24** mqtt-t308, mqtt-t309, mqtt-t310, mqtt-t312, mqtt-t315, mqtt-t316, mqtt-t317, mqtt-t318, mqtt-t320

## A clustered broker says what a lost Redis costs

**Situation.** Redis runs as a cache: in memory, without disk. A clustered broker keeps its
retained messages, persistent sessions and queued messages only there. A team that reads "sessions
survive" expects them to survive Redis too, and learns otherwise in an incident.

**In NestJS.** Nothing; the hand-wired libraries throw from an unhandled `error` event of their
connections or hang the shutdown when Redis is away.

**What Leyyo offers.** The README of `@leyyo/mqtt-aedes-redis` has the table of what holds: a pod
may stop or die, Redis may be away for a while, and a Redis that restarts without its data takes
every retained message, session, queue and will with it. In code: a Redis that cannot be reached
at the start fails the start with a 503 and leaves no listening port; a Redis lost while running
is logged once per connection and once when it is back, the pods subscribe again and messages
cross again; a shutdown while it is away ends within seconds.

**What it brings.**

- The choice is made knowingly: a fleet that must not lose a queued command takes a Redis that
  persists, a durable persistence through `.aedes({ persistence, mq })`, or a broker of its own.
  Leyyo builds no durable store of its own for the clustered broker (the user, 2026-12-23).
- A setup that does not hold is refused instead of half supported: a Redis Cluster and a proxy
  fail the start by name, with the reason and what to use (mqtt-t312).
- A Redis that fails over is supported and measured: on Sentinel the pods follow the new primary
  within seconds, and the README says which acknowledged messages a failover can lose (mqtt-t375,
  mqtt-t376).
- No process that ends on a Redis error, and no deploy that hangs on one.
- Between pods a subscriber with a clean session can miss a QoS 1 message while its pod has lost
  Redis; one with a persistent session gets it at its next connect. The README says so.

**mqtt-u322** mqtt-t311, mqtt-t312, mqtt-t313, mqtt-t314, mqtt-t321, mqtt-t368, mqtt-t375, mqtt-t376

## A pod whose broker lost Redis is seen, and its clients are told the truth

**Situation.** The embedded broker runs on several pods and Redis goes away for a minute. The
pods keep listening, so the load balancer and the dashboard see nothing; devices publish into a
broker that cannot deliver. The team wants the pod marked, and wants to know what a device sees
meanwhile, before it happens in production.

**In NestJS.** Nothing; Aedes with its Redis libraries logs errors of the connections. A health
indicator is written by hand for connections the application did not make. With the libraries'
default connections a command queued during the outage is sent when Redis is back, so a QoS 2
message whose record arrived late is answered as a duplicate and never published, and a
subscribe during the outage ends the process (the stream of retained messages has no error
listener).

**What Leyyo offers.** The broker has a health check, `mqtt-broker-<name>`: it listens, and the
three Redis connections of `AedesRedis` answer; otherwise the check is `DOWN` with the state of
each connection. The check of a clustered broker is critical: the pod is not ready and gets no
new connection until Redis is back, and it is not restarted (the user, 2026-12-23; the broker of
one pod stays non-critical). While Redis is away a publish is refused by closing
its publisher at once, nothing is written late, a subscribe is answered and works when Redis is
back, and a connect is closed without a CONNACK. The README says each case. A QoS 1 or 2
message is acknowledged only once it was published, so a refused one is sent again by its client.

**What it brings.**

- The outage shows on the readiness report, per connection, instead of only in the logs, and no
  device is sent to a pod that would close it: the pod leaves the Service until Redis is back.
- A QoS 2 message sent again after the outage is delivered once, not lost, also when the three
  Redis connections of the pod come back one after the other: the pod takes messages only when
  all of them are back and it is subscribed again.
- A device with a persistent session that reconnects while a command for it is being published
  gets its CONNACK first, so its client library connects.
- No process that ends because a device subscribed at the wrong moment.
- Devices that reconnect by themselves get back in when Redis is back, with their sessions.

**mqtt-u335** mqtt-t325, mqtt-t326, mqtt-t327, mqtt-t328, mqtt-t329, mqtt-t330, mqtt-t331, mqtt-t332, mqtt-t359, mqtt-t360, mqtt-t361, mqtt-t362, mqtt-t365, mqtt-t366, mqtt-t367, mqtt-t369

## Two brokers on one Redis stay apart

**Situation.** Two services run an embedded broker each and share one Redis, or staging and a
preview environment do. Redis pub/sub has one channel space for all databases and users, and the
libraries write fixed keys (`retained`, `clients`): the two brokers would deliver each other's
messages and overwrite each other's sessions.

**In NestJS.** Nothing; a Redis of its own per broker, or key and channel prefixes set by hand in
two libraries.

**What Leyyo offers.** Every key and channel of the broker is under
`<cache prefix>:<namespace>:`. The cache prefix is the service name by default, so two services
are apart without a setting; `AedesRedis.create({ namespace })` separates two brokers of one
service.

**What it brings.**

- A shared Redis is safe by default; no message of one fleet reaches the other.
- The keys of a broker are found and removed by one prefix.

**mqtt-u323** mqtt-t319

## Connections by DI token (planned, todo [8])

**Situation.** `@MqttSubscriber({ mqtt })` and `@MqttPublisher({ mqtt })` take a connection by
name only.

**What Leyyo plans.** A DI token or the instance as the other forms, as for every provider area.

**What it would bring.** A library can ship subscribers bound to a connection without knowing the
name the application gives it.

**mqtt-u25**

## A job in an isolated worker publishes on the main thread's connection

**Situation.** A nightly job runs in an isolated worker of `@leyyo/core` so that its heavy imports
are freed after each run. At its end it must send a command to the devices it checked. A connection
of its own in the worker would start on every run and add one more client to the server per worker
alive.

**In NestJS.** A `worker_threads` worker has none of the application's providers: the team creates a
client in the worker, or posts its own messages to the main thread and carries the correlation id
and the trace by hand.

**What Leyyo offers.** In an isolated worker the `@PublishTopic` methods and `publish` go to the
main thread through `isolated.relay` of `@leyyo/core`, which publishes on its open connection of the
same name, in the context of the worker's call: the message carries the worker's correlation id and
propagated fields, and the headers, metrics and policies are the main thread's. An error of the main
thread (a reserved header) fails the worker's call as its own class. Nothing opens or subscribes in
the worker.

**What it brings.**

- A class moves into a worker without changing how it publishes.
- One connection per pod, whatever runs in its workers.
- About 25 to 27 µs a call (`bench/relay.bench.ts` of the base), against the tens of milliseconds a worker costs anyway.

**mqtt-u220** mqtt-t219

## At parity with NestJS

MQTT 3.1.1 and 5 over TCP, TLS and WebSocket, QoS 0 to 2, retained messages, shared subscriptions
(`group`, `$share/...` on the wire) and MQTT 5 properties are available in Nest's MQTT transport too
(`MqttRecordBuilder`). Leyyo adds the same API over aws-crt, `clearRetained(topic)` and payload
formats (`format: 'text'` or `'binary'` besides JSON); health checks (`mqtt-<name>`, an
UNSUBSCRIBE of a topic no one has) and the metrics `mqtt_messages_published_total`,
`mqtt_messages_received_total` and `mqtt_message_duration_seconds` come built in, where Nest needs
`@nestjs/terminus` and `@willsoto/nestjs-prometheus` with code of its own.

**mqtt-u26** mqtt-t110, mqtt-t118, mqtt-t170, mqtt-t53

**mqtt-e191** mqtt-t119
