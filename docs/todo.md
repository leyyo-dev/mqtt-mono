# Later phases

- [1][acc] **AWS IoT against an account**: `@leyyo/mqtt-aws` runs the shared suite against
  Mosquitto (`MQTT_AWS_AUTH=none`); X.509, SigV4 and custom authorizers are tested only by their
  types until an account is at hand. A refused subscription of aws-crt is untested too (Mosquitto
  grants every filter).
- [2][acc] **Azure** (`@leyyo/mqtt-azure`, when needed): Event Grid's MQTT broker works with the
  MQTT.js driver already; the IoT Hub device SDK (`azure-iot-device-mqtt`) fits devices, not
  services, so it waits for a need.
- [3][low] **Broker over WebSocket**: Aedes listens on TCP only; WebSocket (for browsers and
  devices behind proxies) through `ws`, on a port of its own or on the `http-server`.
- [4][np] **Broker on MQTT 5**: Aedes speaks MQTT 3.1 and 3.1.1 only; when it supports MQTT 5, the
  in-process tests cover the headers too.
- [5][low] **Broker clustering**: Aedes keeps its subscriptions and retained messages in memory;
  several pods need `aedes-persistence-redis` and `mqemitter-redis`, on `@leyyo/cache-redis`.
- [6][nth] **A connection inside the broker**: services in the same process as the broker connect
  over TCP today; a driver on the broker's own `publish` / `subscribe` would skip the socket.
- [8][low] **Instances by token**: `@MqttSubscriber({ mqtt })` and `@MqttPublisher({ mqtt })` take
  a name; a DI token and the instance are the other forms of `prv.6.3`.

## Docs out of date (user, 2026-11-17)

Found while writing `docs/use-cases.md`; the code is right, the docs follow it.

- [9][mid] The README of `@leyyo/mqtt` names `MESSAGING_COMMANDS`; the hub reads
  `HUB_MESSAGING_COMMANDS` (`app-mono/workspaces/hub/src/config/hub-messaging.config.ts`).
