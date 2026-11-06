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

# @leyyo/mqtt-aws

The AWS IoT Core driver of the Leyyo MQTT, on the MQTT 5 client of aws-crt (the client of the AWS
IoT Device SDK v2): X.509 over MQTT, SigV4 over WebSocket, custom authorizers, PKCS#11.

```bash
npm install @leyyo/core @leyyo/mqtt @leyyo/mqtt-aws
```

```ts
// MQTT_AWS_ENDPOINT, MQTT_AWS_CLIENT_ID and, for X.509, MQTT_AWS_CERT_PATH + MQTT_AWS_KEY_PATH
AwsIotMqtt.create('things').attach();

// Any config of aws-crt, e.g. a certificate from memory
const { iot } = awsCrt;
AwsIotMqtt.create('things')
  .aws(
    iot.AwsIotMqtt5ClientConfigBuilder.newDirectMqttBuilderWithMtlsFromMemory(
      endpoint,
      cert,
      key,
    ).build(),
  )
  .attach();
```

- Without `.aws(...)` the config is built from `AwsIotMqttConfig` (`MQTT_AWS_*`) when the
  connection opens: with a certificate and its key X.509 on port 8883, without them SigV4 over
  WebSocket on port 443, signed by the default AWS credentials chain (environment, profile, IRSA
  in EKS, the instance role). `MQTT_AWS_CA_PATH` and `MQTT_AWS_REGION` are optional.
- Always MQTT 5: headers travel as user properties, overlapping subscriptions are told apart by
  their subscription identifiers. AWS IoT has no QoS 2; it refuses it.
- A QoS 1 message is acknowledged once its handlers ran (aws-crt's acknowledgement handle).
- The first connect fails with `MqttUnavailableError`; after that the client reconnects and
  subscribes again on its own.
- A message the policy refuses is a `MqttPublishRefusedError` (with the reason code), a refused
  filter a `MqttSubscriptionRefusedError`, a message over the negotiated packet size a
  `MqttMessageTooLargeError`.
- It works with any MQTT 5 server too: `.aws({ hostName, port })`. Its tests run the shared suite
  against Mosquitto when `MQTT_URL` is set; AWS IoT itself needs an account.
- aws-crt ships native binaries for macOS, Linux (glibc and musl) and Windows; its install script
  only builds from source when none fits, so it stays off (`allowScripts`).
- `native` is the aws-crt client; the library is re-exported as `awsCrt`.
