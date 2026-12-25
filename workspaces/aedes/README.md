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
- `MqttBrokerHost` of `@leyyo/mqtt` starts it at bootstrap and closes it at shutdown; attached
  after that hook, it listens as it is attached ("A broker inside the process" of `@leyyo/mqtt`).
- `native` is the Aedes instance; `Aedes` and its types are re-exported, so applications never
  install the library.
- Subscriptions, retained messages, sessions and wills live in the memory of the process, so one
  pod runs the broker. Several pods share them through Redis with `.cluster(...)` and
  `@leyyo/mqtt-aedes-redis`:
  `.cluster(AedesRedis.create({ cache: 'mqtt' }))`; its README says what holds between pods and
  what a Redis restart loses. With a cluster Aedes is made at each start, from the store the
  cluster opens after the ports are bound (mqtt-t308): `native` throws
  `leyyo.mqtt.aedes.not-started` before the first start, a store that cannot open fails the start
  and leaves no listening port (mqtt-t310), and the close releases the store, also when Aedes does
  not close within 5 seconds (mqtt-t311). `.aedes({ persistence, mq })` still passes instances of
  your own through; next to `.cluster(...)` it is refused (`leyyo.mqtt.aedes.cluster-conflict`,
  mqtt-t309).
- Health: `MqttBrokerHost` registers the check `mqtt-broker-<name>` (`aedes` by default). It
  fails while the broker does not listen, and with `.cluster(...)` it is what the shared store
  answers (`check` of `AedesClusterParts`): `DOWN` with the state of the store's connections
  (mqtt-t330, mqtt-t331). The check is non-critical, so the pod is `DEGRADED` and stays ready,
  unless the store of the cluster says a pod without it takes no traffic (`isCritical` of
  `AedesCluster`, as `AedesRedis` does): then the check is critical and the pod is not ready
  while it fails; never restarted, since liveness asks no check (mqtt-t366). The broker of one
  pod is always non-critical.
- A persistence that fails the read of the retained messages of a new subscription (a shared store
  that is away) is logged; Aedes pipes that stream without an error listener, which would end
  the process. The subscriber has its SUBACK by then and gets no retained message (mqtt-t332).
- Nothing goes to a client before its CONNACK. Aedes restores the subscriptions of a persistent
  session before it answers the connect, and a message published meanwhile went out first, which
  MQTT forbids and after which MQTT.js never tells the client connected; the broker holds such a
  message until the CONNACK is sent (mqtt-t360).
- **Behaviour change (2026-12-25):** a QoS 1 message is acknowledged after it was published, stored
  and queued. Aedes sends the PUBACK first, so a message whose publish failed (the Redis of a
  cluster is away) was acknowledged and lost. Now it gets no PUBACK and its client is closed, as
  with QoS 2, and a client that keeps its message sends it again. The PUBACK comes later by the
  time the publish takes (mqtt-t392). A client that subscribes to the topic it publishes on gets
  its own message after the PUBACK, so a slow handler of it never holds up its publish (mqtt-t397,
  mqtt-t398). While a client does not read its own messages the broker reads nothing more from it,
  also in a cluster, so its memory stays bounded (mqtt-t399 to mqtt-t401). A QoS 2 message goes to its publisher before its PUBREC, as Aedes does: a client
  that reads one packet after another waits for its own handler there.
- A QoS 2 message whose forward failed after Aedes stored it (the message queue of a cluster lost
  its server between the two steps) is not answered as a duplicate when its client sends it again:
  the stored copy is removed, or, when the store fails too, remembered by the pod (a warning, at
  most 10000 messages), so it is published then. A client that comes back on another pod after
  both failed is not covered (mqtt-t361, mqtt-t362).
- A message that another one overtook reaches a connected subscriber. Aedes numbers the messages of
  a broker and drops for each client what is not above the highest number it delivered, to send a
  message once to a client whose filters overlap. With a store on a server, messages of several
  publishers finish in another order than their numbers, and the later ones were dropped: a
  connected subscriber lost QoS 1 and 2 messages in normal operation. The broker remembers the
  last 64 messages of each client instead and drops only a real copy (mqtt-t378).
- Aedes has no shared subscriptions (`$share/...` is a plain filter in MQTT 3.1.1), on one pod and
  on several.
