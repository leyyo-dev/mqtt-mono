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
```
<!-- banner:end -->
<!-- prettier-ignore-end -->

# @leyyo/mqtt-aedes

The broker inside the process for the Leyyo MQTT: the provider of the `mqtt-broker` area, on Aedes,
over TCP. Devices and other MQTT clients connect to it; Aedes speaks MQTT 3.1 and 3.1.1.

```bash
npm install @leyyo/core @leyyo/mqtt @leyyo/mqtt-aedes
```

```ts
AedesProvider.create()
  .aedes({ authenticate, authorizePublish, authorizeSubscribe })
  .broker({ port: 1883 })
  .attach();
```

- `.broker({ port, host })` takes the Leyyo options (1883 and `0.0.0.0` by default; port 0 picks a
  free one), `.aedes(...)` the options of Aedes as they are.
- `MqttBrokerHost` of `@leyyo/mqtt` starts it at bootstrap and closes it at shutdown.
- `native` is the Aedes instance; `Aedes` and its types are re-exported, so applications never
  install the library.
- Subscriptions and retained messages live in memory; several pods need a shared persistence and
  emitter (`.aedes({ persistence, mq })`).
