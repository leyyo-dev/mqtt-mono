import {
  Alias,
  Config,
  Field,
  Port,
  Sealed,
  Secret,
  TransportInsecureConfig,
  type TransportInsecure,
} from '@leyyo/core';
import type { MqttOptions } from '@leyyo/mqtt';
import type { auth } from 'aws-crt';
import type { MqttAwsAuth } from '../mqtt-aws-auth.ts';
import { FQN } from '../leyyo/namespace.ts';

/** The FQN of `MqttAwsConfig`, its token in `.configure(...)`. */
export const MQTT_AWS_CONFIG = FQN.of('MqttAwsConfig');

/** What the environment can carry of an AWS IoT connection: `MqttAwsConfig` implements it. */
export interface MqttAwsConf extends MqttOptions {
  /** The data endpoint of the account, `xxxx-ats.iot.<region>.amazonaws.com`, or a host. */
  readonly endpoint: string;
  /** The port; 8883 for `x509`, 443 for `sigv4`, 1883 for `none` by default. */
  readonly port?: number | undefined;
  /** `x509` when a certificate is given, else `sigv4`, by default. */
  readonly auth?: MqttAwsAuth | undefined;
  /** The client id the policy allows, often the thing name; a random one by default. */
  readonly clientId?: string | undefined;
  /** The path of the device certificate, PEM. */
  readonly certPath?: string | undefined;
  /** The path of its private key, PEM; a mounted secret file. */
  readonly keyPath?: string | undefined;
  /** The path of the Amazon root CA, when the system's store lacks it. */
  readonly caPath?: string | undefined;
  /** The region of SigV4, when the endpoint does not show it. */
  readonly region?: string | undefined;
  /** How long the connection stays alive without packets, 30 to 1200 on AWS IoT; 60 by default. */
  readonly keepAliveSeconds?: number | undefined;
  /** The user name of the CONNECT packet (a custom authorizer, a plain server). */
  readonly username?: string | undefined;
  /** The password of the CONNECT packet. */
  readonly password?: string | undefined;
  /**
   * The exception from the transport policy of `@leyyo/core` (common-1660): off loopback the
   * connection goes with TLS and the certificate verified (`x509`, `sigv4`, or the `tlsCtx` of
   * `.native(...)` for `none`) unless it has `insecure: { reason }`, which lets the plain MQTT of
   * the auth `none` through. The reason is required in `staging` and `production`.
   */
  readonly insecure?: TransportInsecure | undefined;
}

/**
 * The options of an AWS IoT connection: what the environment carries, and the credentials of
 * SigV4 as an object. The client options of aws-crt (TLS from memory or PKCS#11, a custom
 * authorizer, the session behaviour) go to `.native(...)`.
 */
export interface MqttAwsOptions extends MqttAwsConf {
  /** The credentials that sign SigV4; the default chain of the AWS SDK when missing. */
  readonly credentialsProvider?: auth.AwsCredentialsProvider | undefined;
}

/**
 * The config of an AWS IoT connection, `MQTT_AWS_*`, read only when a connection uses it
 * (`.configure(MQTT_AWS_CONFIG)`). aws-crt reads no variable of its own for the connection; the
 * region takes `AWS_REGION` of the AWS SDK as its alias.
 */
@Config(MQTT_AWS_CONFIG, { prefix: 'MQTT_AWS', onDemand: true })
export class MqttAwsConfig implements MqttAwsConf {
  /** `MQTT_AWS_ENDPOINT`: the data endpoint of the account. */
  @Field('leyyo.core.PlainText')
  @Sealed()
  endpoint!: string;
  /** `MQTT_AWS_PORT`: the port; by the auth when missing. */
  @Field('leyyo.core.Integer | undefined')
  @Port()
  @Sealed()
  port: number | undefined;
  /** `MQTT_AWS_AUTH`: `x509`, `sigv4` or `none`. */
  @Field('leyyo.mqtt.aws.MqttAwsAuth | undefined')
  @Sealed()
  auth: MqttAwsAuth | undefined;
  /** `MQTT_AWS_CLIENT_ID`: the client id the policy allows. */
  @Field('leyyo.core.PlainText | undefined')
  @Sealed()
  clientId: string | undefined;
  /** `MQTT_AWS_CERT_PATH`: the path of the device certificate, PEM. */
  @Field('leyyo.core.PlainText | undefined')
  @Sealed()
  certPath: string | undefined;
  /** `MQTT_AWS_KEY_PATH`: the path of its private key, PEM. */
  @Field('leyyo.core.PlainText | undefined')
  @Sealed()
  keyPath: string | undefined;
  /** `MQTT_AWS_CA_PATH`: the path of the Amazon root CA. */
  @Field('leyyo.core.PlainText | undefined')
  @Sealed()
  caPath: string | undefined;
  /** `MQTT_AWS_REGION`, or `AWS_REGION`: the region of SigV4. */
  @Field('leyyo.core.PlainText | undefined')
  @Alias('AWS_REGION')
  @Sealed()
  region: string | undefined;
  /** `MQTT_AWS_KEEP_ALIVE_SECONDS`: how long the connection stays alive without packets. */
  @Field('leyyo.core.Integer | undefined')
  keepAliveSeconds: number | undefined;
  /** `MQTT_AWS_USERNAME`: the user name of the CONNECT packet. */
  @Field('leyyo.core.PlainText | undefined')
  @Sealed()
  username: string | undefined;
  /** `MQTT_AWS_PASSWORD`: the password of the CONNECT packet. */
  @Field('leyyo.core.PlainText | undefined')
  @Secret()
  @Sealed()
  password: string | undefined;
  /** `MQTT_AWS_PREFIX`: a first segment before every topic on the wire. */
  @Field('leyyo.core.PlainText | undefined')
  @Sealed()
  prefix: string | undefined;
  /**
   * `MQTT_AWS_IS_BAGGAGE_TRUSTED`: whether received baggage enters the context. The transport's own
   * setting wins; without one `PROPAGATION_TRUSTED_KINDS` of `@leyyo/core` decides (none by default).
   */
  @Field('boolean | undefined')
  isBaggageTrusted: boolean | undefined;
  /** `MQTT_AWS_HANDLER_TIMEOUT_MS`: how long a handler may take with one message; 60 000 by default. */
  @Field('leyyo.core.Integer | undefined')
  handlerTimeoutMs: number | undefined;
  /** `MQTT_AWS_HANDLER_GRACE_MS`: how long a timed-out handler may take to end; 5 % of the timeout (at least 1000) by default. */
  @Field('leyyo.core.Integer | undefined')
  handlerGraceMs: number | undefined;
  /** `MQTT_AWS_CALL_TIMEOUT_MS`: the longest one call of the connection may take; 120 000 by default, 0 turns it off. */
  @Field('leyyo.core.Integer | undefined')
  callTimeoutMs: number | undefined;
  /** `MQTT_AWS_MAX_PENDING`: the most messages one subscriber holds; 1000 by default. */
  @Field('leyyo.core.Integer | undefined')
  maxPending: number | undefined;
  /**
   * `MQTT_AWS_RETIRED_FILTERS`: the filters an earlier deploy subscribed that this one no longer has, as
   * they went to the server (`$share/<group>/<prefix>/...`), separated by `;`; unsubscribed when
   * a persistent session opens.
   */
  @Field('List<leyyo.core.PlainText> | undefined')
  retiredFilters: string[] | undefined;
  /**
   * `MQTT_AWS_EAGER`: the connection opens at start also without subscribers; off when missing (it
   * opens on its first publish). `MQTT_EAGER` wins over it.
   */
  @Field('boolean | undefined')
  eager: boolean | undefined;
  /**
   * `MQTT_AWS_LISTENERS`: `off` holds its subscribers back at start until
   * `mqttSubscribers.start(...)`; on when missing. `MQTT_LISTENERS` wins over it.
   */
  @Field('boolean | undefined')
  listeners: boolean | undefined;
  /** `MQTT_AWS_INSECURE_REASON`: the exception from the transport policy, with its reason. */
  @Field(TransportInsecureConfig)
  @Sealed()
  insecure!: TransportInsecureConfig;
}
