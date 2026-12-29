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

░█████████████  ░███████ ░████████  ░███████
░██   ░██   ░██░██    ░██░██    ░██░██    ░██
░██   ░██   ░██░██    ░██░██    ░██░██    ░██
░██   ░██   ░██░██    ░██░██    ░██░██    ░██
░██   ░██   ░██ ░███████ ░██    ░██ ░███████
```
<!-- banner:end -->
<!-- prettier-ignore-end -->

_Providers for MQTT publishing, subscriptions, and IoT connections._

🟩 leyyo
🟩 monorepo

🟦 typescript

🟥 x-monorepo

# @leyyo/mqtt-mono

MQTT of the Leyyo platform for Node.js: the MQTT base, its client drivers and a broker inside the
process. An MQTT connection is named; it opens at bootstrap when a subscriber uses it or it is
eager (the memory server of the tests is by default), otherwise on its first publish, and closes at shutdown. Topics are MQTT
topics (`devices/42/telemetry`), filters take `+` and `#`; QoS 0, 1 and 2, retained messages and
shared subscriptions are part of the base. On MQTT 5 publishing writes the correlation id and the
data version as user properties; every received message runs in a context of its own and is
acknowledged once its handlers ran. Each workspace versions on its own.

| Workspace                                                                              | Package                                                                            | What it is                                                         |
| -------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------- | ------------------------------------------------------------------ |
| [base](https://github.com/leyyo-dev/mqtt-mono/tree/main/workspaces/base)               | [`@leyyo/mqtt`](https://www.npmjs.com/package/@leyyo/mqtt)                         | the MQTT base, the `mqtt-broker` area and a memory server          |
| [testing](https://github.com/leyyo-dev/mqtt-mono/tree/main/workspaces/testing)         | [`@leyyo/mqtt-testing`](https://www.npmjs.com/package/@leyyo/mqtt-testing)         | the shared driver tests, on Vitest; a dev dependency of tests only |
| [aedes](https://github.com/leyyo-dev/mqtt-mono/tree/main/workspaces/aedes)             | [`@leyyo/mqtt-aedes`](https://www.npmjs.com/package/@leyyo/mqtt-aedes)             | the broker inside the process, on Aedes (MQTT 3.1.1, over TCP)     |
| [js](https://github.com/leyyo-dev/mqtt-mono/tree/main/workspaces/js)                   | [`@leyyo/mqtt-js`](https://www.npmjs.com/package/@leyyo/mqtt-js)                   | the MQTT.js driver: MQTT 3.1.1 and 5 over TCP, TLS and WebSocket   |
| [aedes-redis](https://github.com/leyyo-dev/mqtt-mono/tree/main/workspaces/aedes-redis) | [`@leyyo/mqtt-aedes-redis`](https://www.npmjs.com/package/@leyyo/mqtt-aedes-redis) | several pods of the broker: Aedes's state and messages in Redis    |
| [aws](https://github.com/leyyo-dev/mqtt-mono/tree/main/workspaces/aws)                 | [`@leyyo/mqtt-aws`](https://www.npmjs.com/package/@leyyo/mqtt-aws)                 | the AWS IoT Core driver, on aws-crt (X.509, SigV4, authorizers)    |

Planned packages are in `workspaces.md`, the decisions in `docs/decisions.md`, later phases in
`docs/todo.md` of leyyo/common-mono.

## Commands

| Command                    | What it does                                                                |
| -------------------------- | --------------------------------------------------------------------------- |
| `npm run check`            | typecheck, lint, format check, knip and the tests                           |
| `npm run build`            | builds every workspace into its `dist/`                                     |
| `npm test`                 | runs the tests; the MQTT 5 suite runs only when its server is given (below) |
| `npm run fix`              | formats and fixes lint problems                                             |
| `leyyo commit "<message>"` | commits everything, raising the version of every workspace when needed      |
| `leyyo publish`            | pushes, tests, builds and publishes every workspace the registry lacks      |

The client connections are data sources (the leyyo `dsr` rule):
`MqttJs.create().configure(MQTT_JS_CONFIG).attach()` reads `MQTT_JS_*`, `.configure({ url })` takes
the options; the default name is `main`. The broker inside the process stays a provider (the
`mqtt-broker` area) and always listens at start (mqtt-t73). `@leyyo/mqtt-js` was `@leyyo/mqtt-mqttjs`.

A client driver loads its library only when its connection opens, so importing it loads none. The
library is re-exported from the driver's `/sdk` entry only, never from its main entry: a project
that imported `mqttjs` from `@leyyo/mqtt-js` or `awsCrt` from `@leyyo/mqtt-aws` imports it from
`@leyyo/mqtt-js/sdk` or `@leyyo/mqtt-aws/sdk` (breaking; mqtt-t202, mqtt-t203).

The MQTT.js driver runs the shared suite against an Aedes broker in the test process every time;
the MQTT.js and AWS drivers run it against a real server on MQTT 5 when their keys are set
(`MQTT_JS_URL`, `MQTT_AWS_ENDPOINT`; the test keys table is in `CONTRIBUTING.md`).
