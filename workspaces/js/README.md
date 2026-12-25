<!-- prettier-ignore-start -->
<!-- banner:start -->
```text
                            ░██      ░██       ░██
                            ░██      ░██
░█████████████  ░████████░████████░████████    ░██ ░███████
░██   ░██   ░██░██    ░██   ░██      ░██░██████░██░██
░██   ░██   ░██░██    ░██   ░██      ░██       ░██ ░███████
░██   ░██   ░██░██   ░███   ░██      ░██       ░██       ░██
░██   ░██   ░██ ░█████░██    ░████    ░████    ░██ ░███████
                      ░██                      ░██
                      ░██                    ░███
```
<!-- banner:end -->
<!-- prettier-ignore-end -->

🟩 leyyo
🟩 mqtt
🟩 mqttjs
🟩 experimental

🟦 typescript

🟥 x-be-component
🟥 x-mr-child

Stability: experimental, no stability promise yet.

# @leyyo/mqtt-js

The MQTT.js driver of the Leyyo MQTT: MQTT 3.1.1 and 5 over TCP, TLS and WebSocket, to any server
(Mosquitto, EMQX, HiveMQ, AWS IoT, Azure Event Grid, Aedes). It was `@leyyo/mqtt-mqttjs`.

```bash
npm install @leyyo/core @leyyo/util-retry @leyyo/mqtt @leyyo/mqtt-js
```

```ts
// MQTT_JS_URL=mqtts://broker:8883, MQTT_JS_USERNAME, MQTT_JS_PASSWORD
MqttJs.configure(MQTT_JS_CONFIG);
// MQTT_JS_DEVICES_URL, MQTT_JS_DEVICES_CLIENT_ID, ...
MqttJs.named('devices').configure(MQTT_JS_CONFIG);
// options in code, no environment variable; the last will and TLS through .native(...)
MqttJs.create('devices')
  .configure({ url: 'mqtts://broker:8883', clientId: 'gateway', clean: false })
  .native({ will, ca })
  .attach();
```

- `.configure(...)` is required, once: the options (`MqttJsOptions`), or the config
  (`MQTT_JS_CONFIG`, `MqttJsConfig` or an arrow returning it), read and checked at bootstrap. The
  default name is `main` (`MQTT_JS_*`); another name adds itself to the prefix
  (`MQTT_JS_DEVICES_*`).
- The connection opens at bootstrap when a subscriber uses it or it is eager (`eager: true`,
  `MQTT_JS_EAGER`, or `MQTT_EAGER` of `@leyyo/mqtt`, which wins); otherwise on its first publish
  (or other call). MQTT.js is loaded then, not when the package is imported, so a wrong password
  shows on that first call. `listeners: false` (`MQTT_JS_LISTENERS=off`, or `MQTT_LISTENERS`)
  holds its subscribers back until `mqttSubscribers.start(...)` (see `@leyyo/mqtt`).
- `.native(...)` is optional, once: the client options of MQTT.js (`IClientOptions`: TLS, the last
  will, properties, ...). The URL and the options win over it, with a warning.
- MQTT 5 by default; `protocolVersion: 4` for MQTT 3.1.1, without headers.
- A persistent session (`clean: false`) on MQTT 5 sends a session expiry with the CONNECT:
  `sessionExpirySeconds`, else `properties.sessionExpiryInterval` of `.native(...)`, else one day
  (86 400). MQTT 5 ends a session without one when the connection closes, so the server would keep
  nothing between two connections; past the expiry it drops the session and its queued messages.
  MQTT 3.1.1 has no expiry: the server keeps a persistent session as long as it wants.
  With `listeners: false` the start refuses it (`leyyo.mqtt.persistent-held-back`): its queue
  would come before the held-back subscribers.
  The server keeps the filters of an earlier deploy too: see "A filter a deploy removed" in the
  README of `@leyyo/mqtt`.
- A publish or a filter the server refused for a quota (MQTT 5 reason code 0x97) is a
  `MqttQuotaError` (429), which does not mark the connection down; other refusals are
  `MqttPublishRefusedError` / `MqttSubscriptionRefusedError`.
- The first connect fails with `MqttUnavailableError` when the server cannot be reached; after
  that the client reconnects and subscribes again on its own. An open while it reconnects (the
  host's probe of a connection that is down) ends that client first, so there is never a second
  client with the same client id (mqtt-t148); the new client subscribes every subscriber again.
- A message is acknowledged once its handlers ran; MQTT.js handles the messages of a connection
  one at a time, so a slow handler holds the others (and the keepalive answers behind them). A
  handler that takes longer than `handlerTimeoutMs` (60 000 by default) is logged as failed and
  its message acknowledged, so a hung handler never stalls the client (mqtt-t120, mqtt-t62). Busy subscribers get a
  connection of their own.
- A handler may publish, subscribe and unsubscribe on its own connection. MQTT.js reads the
  server's answer (PUBACK, SUBACK) only after the handler ended, so such a call resolves once
  MQTT.js took it: a QoS 1 or 2 message once it is in the client's outgoing store (MQTT.js sends
  it again after a reconnect until the server acknowledges it), a subscribe once it is sent. A
  refusal that comes later is logged as an error instead of thrown. Calls from outside a handler
  wait for the server.
- A refused filter is a `MqttSubscriptionRefusedError`; a message over the server's maximum packet
  size a `MqttMessageTooLargeError`, before it is sent. The whole packet counts (header, topic,
  properties and payload), not the payload alone. An MQTT 5 server announces its limit; on
  MQTT 3.1.1 it cannot and closes the connection instead, so give it as `maxPacketBytes`
  (`MQTT_JS_MAX_PACKET_BYTES`), e.g. 1048576 for a broker of `@leyyo/mqtt-aedes` with its default,
  or `max_packet_size` of Mosquitto (mqtt-t385, mqtt-t386).
- A stored QoS 1 or 2 message on which the server closed five connections in a row, over at least
  two minutes (too large, or a topic it does not allow), is given up: an error is logged, its publish, when still awaited,
  fails with `MqttPublishRefusedError`, and the messages behind it go out (mqtt-t384). An outage
  never counts: only a connection the server accepted and then closed on that message does.
  Until then the message is kept and the ones behind it wait; the fifth close logs a warning.

  **Behaviour change (2026-12-25):** the two minutes are new. A server whose own store is away for
  a few seconds closes on a good message too, which was given up within a second (mqtt-t396). A
  message that is really too large now holds the connection for two minutes and its publish ends
  with `MqttTimeoutError` at `callTimeoutMs`; set `maxPacketBytes`, so it fails before it is sent.

  **Behaviour change (2026-12-24):** before, only the payload was measured, and MQTT.js sent such
  a message again after every reconnect without end, so nothing else got through the connection.

- `native` is the MQTT.js client; before the connection is open it throws `leyyo.mqtt.not-open`.
  Await `connect()` before reading it, read it after a publish, or make the connection eager.
- MQTT.js is re-exported as `mqttjs` from the `/sdk` entry only, for its types and what Leyyo does
  not offer; applications never install it:

  ```ts
  import { mqttjs } from '@leyyo/mqtt-js/sdk';
  ```

  The main entry (`@leyyo/mqtt-js`) no longer exports `mqttjs`; a project that imported it from
  there imports it from `@leyyo/mqtt-js/sdk` (breaking).

**Behaviour change (2026-12-03, common-1660):** off loopback the connection must be protected by
TLS with the server's certificate verified, in every environment, through the transport policy of
`@leyyo/core` (`transportPolicy`). Before, `mqtt://` and `ws://` URLs (with the user name and the
password of the CONNECT in plain text) went as they were.

- Off loopback, an `mqtt://` or `ws://` URL, or `mqtts://` / `wss://` with
  `.native({ rejectUnauthorized: false })`, is refused at attach (or when the config is read, at
  start) with `leyyo.core.transport.refused`. On loopback (`localhost`, `127.0.0.1`, `::1`)
  nothing changes. The scheme of the URL decides; TLS is never turned on by the driver
  (mqtt-t248, mqtt-t250).
- Fix: use `mqtts://` or `wss://` and give a private CA as `.native({ ca })`, never
  `rejectUnauthorized: false`. Only when something else protects the path (a service mesh doing
  mTLS, a server on a closed network), give the connection an exception with its reason,
  `.configure({ ..., insecure: { reason: 'mTLS by the mesh' } })` or `MQTT_JS_INSECURE_REASON`, or
  trust the network of the deployment (`TRANSPORT_TRUSTED_HOSTS`). The reason is required in
  `staging` and `production`; every exception is warned about once and listed in the health output
  (`transport-exceptions`).

## Keys

| Key                              | Field                  | Notes                                                                                       |
| -------------------------------- | ---------------------- | ------------------------------------------------------------------------------------------- |
| `MQTT_JS_URL`                    | `url`                  | required; `mqtt`, `mqtts`, `ws`, `wss`; secret (may hold a password)                        |
| `MQTT_JS_USERNAME`               | `username`             |                                                                                             |
| `MQTT_JS_PASSWORD`               | `password`             | secret                                                                                      |
| `MQTT_JS_CLIENT_ID`              | `clientId`             | random by default                                                                           |
| `MQTT_JS_PROTOCOL_VERSION`       | `protocolVersion`      | 3, 4 or 5; 5 by default                                                                     |
| `MQTT_JS_KEEPALIVE_SECONDS`      | `keepaliveSeconds`     | 60 by default                                                                               |
| `MQTT_JS_CLEAN`                  | `clean`                | true by default                                                                             |
| `MQTT_JS_SESSION_EXPIRY_SECONDS` | `sessionExpirySeconds` | how long a persistent session outlives its connection (MQTT 5); one day (86 400) by default |
| `MQTT_JS_CONNECT_TIMEOUT_MS`     | `connectTimeoutMs`     | 30 000 by default                                                                           |
| `MQTT_JS_RECONNECT_PERIOD_MS`    | `reconnectPeriodMs`    | 1000 by default, 0 for none                                                                 |
| `MQTT_JS_MAX_PACKET_BYTES`       | `maxPacketBytes`       | the largest packet the server takes; needed on MQTT 3.1.1; no limit by default              |
| `MQTT_JS_SOCKS_PROXY`            | `socksProxy`           | alias `MQTTJS_SOCKS_PROXY` of MQTT.js                                                       |
| `MQTT_JS_PREFIX`                 | `prefix`               | a first topic segment on the wire                                                           |
| `MQTT_JS_IS_BAGGAGE_TRUSTED`     | `isBaggageTrusted`     | received baggage enters the context; unset leaves it to `PROPAGATION_TRUSTED_KINDS`         |
| `MQTT_JS_HANDLER_TIMEOUT_MS`     | `handlerTimeoutMs`     | how long a handler may take with one message; 60 000 by default                             |
| `MQTT_JS_HANDLER_GRACE_MS`       | `handlerGraceMs`       | how long a timed-out handler may take to end; 5 % of the timeout (at least 1000) by default |
| `MQTT_JS_CALL_TIMEOUT_MS`        | `callTimeoutMs`        | the longest one call may take; 120 000 by default, 0 turns it off                           |
| `MQTT_JS_MAX_PENDING`            | `maxPending`           | the most messages one subscriber holds; 1000 by default                                     |
| `MQTT_JS_RETIRED_FILTERS`        | `retiredFilters`       | filters of an earlier deploy to unsubscribe from a persistent session, split by `;`         |
| `MQTT_JS_EAGER`                  | `eager`                | opens at bootstrap also without subscribers; off by default; `MQTT_EAGER` wins              |
| `MQTT_JS_LISTENERS`              | `listeners`            | `off` holds its subscribers back until `mqttSubscribers.start(...)`; `MQTT_LISTENERS` wins  |
| `MQTT_JS_INSECURE_REASON`        | `insecure.reason`      | the exception from the transport policy                                                     |

## Tests

Against Aedes (MQTT 3.1.1) in the test process always, and against `ly-mosquitto` (Mosquitto 2,
MQTT 5) when `MQTT_JS_URL` is set, with `MQTT_JS_USERNAME` and `MQTT_JS_PASSWORD`.
