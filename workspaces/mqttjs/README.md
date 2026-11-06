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

                            ░██      ░██   ░██
                            ░██      ░██
░█████████████  ░████████░████████░████████░██ ░███████
░██   ░██   ░██░██    ░██   ░██      ░██   ░██░██
░██   ░██   ░██░██    ░██   ░██      ░██   ░██ ░███████
░██   ░██   ░██░██   ░███   ░██      ░██   ░██       ░██
░██   ░██   ░██ ░█████░██    ░████    ░████░██ ░███████
                      ░██                  ░██
                      ░██                ░███
```
<!-- banner:end -->
<!-- prettier-ignore-end -->

# @leyyo/mqtt-mqttjs

The MQTT.js driver of the Leyyo MQTT: MQTT 3.1.1 and 5 over TCP, TLS and WebSocket, to any server
(Mosquitto, EMQX, HiveMQ, AWS IoT, Azure Event Grid, Aedes).

```bash
npm install @leyyo/core @leyyo/mqtt @leyyo/mqtt-mqttjs
```

```ts
MqttJs.create().attach(); // MQTT_URL=mqtts://broker:8883, MQTT_USERNAME, MQTT_PASSWORD
MqttJs.create('devices').mqttjs({ url, clientId, clean: false, will }).attach();
```

- `MQTT_URL`, `MQTT_USERNAME` and `MQTT_PASSWORD` (`MqttJsConfig`) are read when the connection
  opens, unless `.mqttjs({ url })` gives the server; the credentials then come from the code too.
- MQTT 5 by default; `.mqttjs({ protocolVersion: 4 })` for MQTT 3.1.1, without headers.
- The first connect fails with `MqttUnavailableError` when the server cannot be reached; after
  that the client reconnects and subscribes again on its own.
- A message is acknowledged once its handlers ran; MQTT.js handles the messages of a connection
  one at a time, so a slow handler holds the others. Busy subscribers get a connection of their
  own.
- A refused filter is a `MqttSubscriptionRefusedError`; a message over the server's maximum packet
  size a `MqttMessageTooLargeError`.
- `native` is the MQTT.js client; the library is re-exported as `mqttjs`.
- Tested against Aedes (MQTT 3.1.1) in the test process and against Mosquitto 2 (MQTT 5) with
  `MQTT_URL`: `docker run --rm -p 1883:1883 eclipse-mosquitto:2` with a config that has
  `listener 1883` and `allow_anonymous true`.
