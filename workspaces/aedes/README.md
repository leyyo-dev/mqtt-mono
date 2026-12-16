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

🟩 leyyo
🟩 mqtt
🟩 broker
🟩 aedes
🟩 experimental
🟩 node-only

🟦 typescript

🟥 x-be-component
🟥 x-mr-child

Stability: experimental, no stability promise yet.

Runtime: Node.js only (aedes).

# @leyyo/mqtt-aedes

The broker inside the process for the Leyyo MQTT: the provider of the `mqtt-broker` area, on Aedes,
over TCP and, on a second port, over WebSocket. Devices and other MQTT clients connect to it; Aedes speaks MQTT 3.1 and 3.1.1.

```bash
npm install @leyyo/core @leyyo/util-retry @leyyo/mqtt @leyyo/mqtt-aedes
```

```ts
AedesProvider.create()
  .aedes({ authenticate, authorizePublish, authorizeSubscribe })
  .broker({ port: 1883 })
  .attach();
```

- `.broker({ port, host, isAnonymousAllowed })` takes the Leyyo options (1883 and `127.0.0.1` by
  default; port 0 picks a free one), `.aedes(...)` the options of Aedes as they are.
- On a host other than loopback (`0.0.0.0`) the broker refuses to start without `authenticate`
  (`leyyo.mqtt.unauthenticated-broker`): anyone who reaches the port could publish and subscribe.
  Only for local development, `.broker({ host: '0.0.0.0', isAnonymousAllowed: true })` lets
  anonymous clients in.
- `.broker({ wsPort: 8083 })` adds MQTT over WebSocket on a port of its own
  (`ws://host:8083`, the subprotocol `mqtt`), for browsers and for devices behind proxies that pass
  only HTTP (mqtt-t284). It listens on the same host, with the same `authenticate` and the same
  packet limit; a client that names no MQTT subprotocol is closed (1002), and a request that is no
  upgrade is answered 426. `broker.address.wsPort` is the port once it listens (0 picks a free
  one). It ends no TLS: `wss` is the ingress's, in front of it.
- An error of the TCP server after the start (`EMFILE`, ...) is logged and the broker keeps
  running; client errors are logged without the client id, which names a device.
- `MqttBrokerHost` of `@leyyo/mqtt` starts it at bootstrap and closes it at shutdown.
- `native` is the Aedes instance; `Aedes` and its types are re-exported, so applications never
  install the library.
- Subscriptions and retained messages live in memory; several pods need a shared persistence and
  emitter (`.aedes({ persistence, mq })`).
