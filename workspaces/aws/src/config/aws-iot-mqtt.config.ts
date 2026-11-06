import { Config, Field } from '@leyyo/core';

/**
 * Settings of the AWS IoT Core connection (`MQTT_AWS_*`), used when `.aws(...)` gives no client
 * config of its own. With a certificate and a key it connects over MQTT with X.509 (port 8883),
 * without them over WebSocket signed with SigV4 by the default AWS credentials chain (port 443).
 * A second connection reads its own section (`forkConfig`) and builds its config itself.
 */
@Config('leyyo.mqtt.aws.AwsIotMqttConfig', { prefix: 'MQTT_AWS' })
export class AwsIotMqttConfig {
  /** The data endpoint of the account, `xxxx-ats.iot.<region>.amazonaws.com` (`MQTT_AWS_ENDPOINT`). */
  @Field('text | undefined') endpoint: string | undefined;

  /** The client id the policy allows, often the thing name (`MQTT_AWS_CLIENT_ID`). */
  @Field('text | undefined') clientId: string | undefined;

  /** The path of the device certificate, PEM (`MQTT_AWS_CERT_PATH`). */
  @Field('text | undefined') certPath: string | undefined;

  /** The path of its private key, PEM; a mounted secret file (`MQTT_AWS_KEY_PATH`). */
  @Field('text | undefined') keyPath: string | undefined;

  /** The path of the Amazon root CA, when the system's store lacks it (`MQTT_AWS_CA_PATH`). */
  @Field('text | undefined') caPath: string | undefined;

  /** The region of SigV4, when the endpoint does not show it (`MQTT_AWS_REGION`). */
  @Field('text | undefined') region: string | undefined;
}
