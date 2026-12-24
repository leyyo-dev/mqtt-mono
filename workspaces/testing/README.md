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

   ░██                        ░██   ░██
   ░██                        ░██
░████████░███████  ░███████░████████░██░████████  ░████████
   ░██  ░██    ░██░██         ░██   ░██░██    ░██░██    ░██
   ░██  ░█████████ ░███████   ░██   ░██░██    ░██░██    ░██
   ░██  ░██              ░██  ░██   ░██░██    ░██░██   ░███
    ░████░███████  ░███████    ░████░██░██    ░██ ░█████░██
                                                        ░██
                                                  ░███████
```
<!-- banner:end -->
<!-- prettier-ignore-end -->

🟩 leyyo
🟩 mqtt
🟩 testing
🟩 stable
🟩 node-only

🟦 typescript

🟥 x-be-component
🟥 x-mr-child

Stability: stable — follows semantic versioning from 1.0.

Runtime: Node.js only (test tooling).

# @leyyo/mqtt-testing

The shared tests of the mqtt packages, on Vitest: every package built on `@leyyo/mqtt` runs
them from its own test file against its own connection, so all of them keep the same behaviour.

```bash
npm install --save-dev vitest @leyyo/mqtt-testing
```

```ts
import { mqttSuite } from '@leyyo/mqtt-testing';

mqttSuite(2, async (prefix) => ({ mqtt, dispose }), 10_000);
```

It is a test package: a dev dependency of tests only, never a dependency of production code, so
an application installed with `npm ci --omit=dev` carries neither it nor Vitest. The fakes that
need no Vitest (memory drivers and helpers) stay in `@leyyo/mqtt/testing`.

## Exports

- `mqttSuite`: the behaviour every MQTT driver must have; it closes the connection at the end, before `dispose`; on MQTT 3.1.1 it checks that no header travels and that a `deadline` is refused; on MQTT 5 that a message past its `deadline` is not handled and one in time gives its handler the time left. A hook attached after the subscribers started learns their filters and the declared ones once, and what is subscribed, read and published from then on (mqtt-t379); the suite attaches it with `sourceHooks.hook` and resets the hooks of every data source (`sourceHooks.$testReset`) after that test, so a file that needs hooks of its own attaches them in its own tests.

Types:

- `MqttSuiteFactory`: opens a connection; `prefix` is the first segment of every topic of the run, made of the process id, the time the suite starts and the count of suites started in this process (`t<pid>x<ms>n<count>`), so runs on one server at the same time, and two suites started in the same millisecond, keep to topics of their own.
- `MqttSuiteTarget`: a connected MQTT connection, with how to clean up afterwards.
