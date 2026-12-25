<!-- prettier-ignore-start -->
<!-- banner:start -->
```text
                            ░██      ░██
                            ░██      ░██
░█████████████  ░████████░████████░████████░██████ ░██    ░██    ░██ ░███████
░██   ░██   ░██░██    ░██   ░██      ░██░██████ ░██░██    ░██    ░██░██
░██   ░██   ░██░██    ░██   ░██      ░██   ░███████ ░██  ░████  ░██  ░███████
░██   ░██   ░██░██   ░███   ░██      ░██  ░██   ░██  ░██░██ ░██░██         ░██
░██   ░██   ░██ ░█████░██    ░████    ░████░█████░██  ░███   ░███    ░███████
                      ░██
                      ░██
```
<!-- banner:end -->
<!-- prettier-ignore-end -->

🟩 leyyo
🟩 mqtt
🟩 aws
🟩 iot
🟩 experimental

🟦 typescript

🟥 x-be-component
🟥 x-mr-child

Stability: experimental, no stability promise yet.

# @leyyo/mqtt-aws

The AWS IoT Core driver of the Leyyo MQTT, on the MQTT 5 client of aws-crt (the client of the AWS
IoT Device SDK v2): X.509 over MQTT, SigV4 over WebSocket, custom authorizers, PKCS#11.

```bash
npm install @leyyo/core @leyyo/util-retry @leyyo/mqtt @leyyo/mqtt-aws
```

```ts
import { awsCrt } from '@leyyo/mqtt-aws/sdk'; // aws-crt, for the last example

// MQTT_AWS_ENDPOINT, MQTT_AWS_CLIENT_ID and, for X.509, MQTT_AWS_CERT_PATH + MQTT_AWS_KEY_PATH
MqttAws.configure(MQTT_AWS_CONFIG);
// MQTT_AWS_THINGS_ENDPOINT, ...
MqttAws.named('things').configure(MQTT_AWS_CONFIG);

// Options in code: SigV4 with own credentials
MqttAws.named('things').configure({ endpoint, clientId, credentialsProvider });

// A certificate from memory: the transport of aws-crt through .native(...), no auth of Leyyo's
const { iot } = awsCrt;
MqttAws.create('things')
  .configure({ endpoint, clientId, auth: 'none', port: 8883 })
  .native(
    iot.AwsIotMqtt5ClientConfigBuilder.newDirectMqttBuilderWithMtlsFromMemory(
      endpoint,
      cert,
      key,
    ).build(),
  )
  .attach();
```

- `.configure(...)` is required, once: the options (`MqttAwsOptions`), or the config
  (`MQTT_AWS_CONFIG`, `MqttAwsConfig` or an arrow returning it), read and checked at bootstrap. The default
  name is `main` (`MQTT_AWS_*`); another name adds itself to the prefix (`MQTT_AWS_THINGS_*`).
  The config carries what the environment can (`MqttAwsConf`); the credentials of SigV4 as an
  object (`credentialsProvider`) come only from code.
- The connection opens at bootstrap when a subscriber uses it or it is eager (`eager: true`,
  `MQTT_AWS_EAGER`, or `MQTT_EAGER` of `@leyyo/mqtt`, which wins); otherwise on its first publish
  (or other call). aws-crt, with its native part, is loaded then, not when the package is
  imported, so refused credentials show on that first call. `listeners: false`
  (`MQTT_AWS_LISTENERS=off`, or `MQTT_LISTENERS`) holds its subscribers back until
  `mqttSubscribers.start(...)` (see `@leyyo/mqtt`); a rejoining `sessionBehavior` in
  `.native(...)` (a persistent session) is refused with it (`leyyo.mqtt.persistent-held-back`).
- `auth` says how it signs in: `x509` (the default with a certificate) builds X.509 from the files
  on port 8883; `sigv4` (the default without one) SigV4 over WebSocket on port 443, signed by the
  default AWS credentials chain (environment, profile, IRSA in EKS, the instance role) or
  `credentialsProvider`; `none` adds nothing of its own (port 1883): a plain MQTT 5 server, or the
  transport given in `.native(...)` (a certificate from memory, PKCS#11, a custom authorizer).
- `.native(...)` is optional, once: the client config of aws-crt (`Mqtt5ClientConfig`). The
  endpoint, the port, the transport of the auth and the connect properties of the options
  (`clientId`, `username`, `password`, `keepAliveSeconds`) win over it, with a warning.
- Always MQTT 5: headers travel as user properties, overlapping subscriptions are told apart by
  their subscription identifiers. AWS IoT has no QoS 2; it refuses it.
- A QoS 1 message is acknowledged once its handlers ran (aws-crt's acknowledgement handle).
- The first connect fails with `MqttUnavailableError`; after that the client reconnects on its
  own. After a reconnect into a new session (`sessionPresent` false: the session is clean by
  default) every subscriber is subscribed again, since aws-crt does not do it. An open while the
  client reconnects (the host's probe) ends that client first and subscribes on the new one, also
  when tries in between failed (mqtt-t395).
- A message the policy refuses is a `MqttPublishRefusedError` (with the reason code), a refused
  filter a `MqttSubscriptionRefusedError`, a message over the negotiated packet size a
  `MqttMessageTooLargeError`. A publish or a filter refused for a quota (reason code 0x97) is a
  `MqttQuotaError` (429), an operation whose acknowledgement did not come in time
  (`AWS_ERROR_MQTT…TIMEOUT`) a `MqttTimeoutError` (504); neither marks the connection down.
- **Behaviour change (2026-12-25):** the packet size compared with the server's limit is the whole
  packet (topic, properties and payload), as the server counts it. A message whose payload fitted
  and whose packet did not was a `MqttUnavailableError`, which marks the connection down; it is a
  `MqttMessageTooLargeError` now (mqtt-t393).
- aws-crt ships native binaries for macOS, Linux (glibc and musl) and Windows; its install script
  only builds from source when none fits, so it stays off (`allowScripts`).
- `native` is the aws-crt client; before the connection is open it throws `leyyo.mqtt.not-open`.
  Await `connect()` before reading it, read it after a publish, or make the connection eager.
- aws-crt is re-exported as `awsCrt` from the `/sdk` entry only, for its config builders and
  types; applications never install it: `import { awsCrt } from '@leyyo/mqtt-aws/sdk'`. The main
  entry (`@leyyo/mqtt-aws`) no longer exports `awsCrt`; a project that imported it from there
  imports it from `@leyyo/mqtt-aws/sdk` (breaking). Importing `/sdk` loads aws-crt.

**Behaviour change (2026-12-03, common-1660):** off loopback the connection must be protected by
TLS with the server's certificate verified, in every environment, through the transport policy of
`@leyyo/core` (`transportPolicy`). Before, the auth `none` went as plain MQTT on port 1883 (with
the user name and the password of the CONNECT in plain text) to any host.

- `x509` and `sigv4` always run over verified TLS and change nothing (mqtt-t251). Off loopback, the auth
  `none` without a TLS context in `.native(...)` (`tlsCtx`, as the config builders of aws-crt
  make it) is refused at attach (or when the config is read, at start) with
  `leyyo.core.transport.refused`. On loopback (`localhost`, `127.0.0.1`, `::1`) nothing changes.
- aws-crt's TLS context is opaque: a `tlsCtx` given in `.native(...)` is reported as verified,
  since whether it checks the server (`verify_peer`) cannot be read back. Never turn the check off
  there.
- Fix: use `x509` or `sigv4`, or give the transport in `.native(...)` (a certificate from memory,
  as above). Only when something else protects the path (a service mesh doing mTLS, a server on a
  closed network), give the connection an exception with its reason,
  `.configure({ ..., insecure: { reason: 'mTLS by the mesh' } })` or `MQTT_AWS_INSECURE_REASON`, or
  trust the network of the deployment (`TRANSPORT_TRUSTED_HOSTS`). The reason is required in
  `staging` and `production`; every exception is warned about once and listed in the health output
  (`transport-exceptions`).

## Keys

| Key                           | Field              | Notes                                                                                       |
| ----------------------------- | ------------------ | ------------------------------------------------------------------------------------------- |
| `MQTT_AWS_ENDPOINT`           | `endpoint`         | required; the data endpoint, or a host                                                      |
| `MQTT_AWS_PORT`               | `port`             | 8883, 443 or 1883 by the auth                                                               |
| `MQTT_AWS_AUTH`               | `auth`             | `x509`, `sigv4` or `none`                                                                   |
| `MQTT_AWS_CLIENT_ID`          | `clientId`         | the client id the policy allows                                                             |
| `MQTT_AWS_CERT_PATH`          | `certPath`         | the device certificate, PEM                                                                 |
| `MQTT_AWS_KEY_PATH`           | `keyPath`          | its private key, PEM; a mounted secret file                                                 |
| `MQTT_AWS_CA_PATH`            | `caPath`           | the Amazon root CA, when the system lacks it                                                |
| `MQTT_AWS_REGION`             | `region`           | alias `AWS_REGION`                                                                          |
| `MQTT_AWS_KEEP_ALIVE_SECONDS` | `keepAliveSeconds` | 60 by default; 30 to 1200 on AWS IoT                                                        |
| `MQTT_AWS_USERNAME`           | `username`         | of the CONNECT packet                                                                       |
| `MQTT_AWS_PASSWORD`           | `password`         | secret                                                                                      |
| `MQTT_AWS_PREFIX`             | `prefix`           | a first topic segment on the wire                                                           |
| `MQTT_AWS_IS_BAGGAGE_TRUSTED` | `isBaggageTrusted` | received baggage enters the context; unset leaves it to `PROPAGATION_TRUSTED_KINDS`         |
| `MQTT_AWS_HANDLER_TIMEOUT_MS` | `handlerTimeoutMs` | how long a handler may take with one message; 60 000 by default                             |
| `MQTT_AWS_HANDLER_GRACE_MS`   | `handlerGraceMs`   | how long a timed-out handler may take to end; 5 % of the timeout (at least 1000) by default |
| `MQTT_AWS_CALL_TIMEOUT_MS`    | `callTimeoutMs`    | the longest one call may take; 120 000 by default, 0 turns it off                           |
| `MQTT_AWS_MAX_PENDING`        | `maxPending`       | the most messages one subscriber holds; 1000 by default                                     |
| `MQTT_AWS_RETIRED_FILTERS`    | `retiredFilters`   | filters of an earlier deploy to unsubscribe from a persistent session, split by `;`         |
| `MQTT_AWS_EAGER`              | `eager`            | opens at bootstrap also without subscribers; off by default; `MQTT_EAGER` wins              |
| `MQTT_AWS_LISTENERS`          | `listeners`        | `off` holds its subscribers back until `mqttSubscribers.start(...)`; `MQTT_LISTENERS` wins  |
| `MQTT_AWS_INSECURE_REASON`    | `insecure.reason`  | the exception from the transport policy                                                     |

## Tests

The shared suite runs when `MQTT_AWS_ENDPOINT` is set; against `ly-mosquitto` with
`MQTT_AWS_ENDPOINT=127.0.0.1`, `MQTT_AWS_PORT=31883`, `MQTT_AWS_AUTH=none`, `MQTT_AWS_USERNAME` and
`MQTT_AWS_PASSWORD`. AWS IoT itself needs an account.
