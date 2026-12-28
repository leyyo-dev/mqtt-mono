import {
  Alias,
  Config,
  Field,
  Sealed,
  Secret,
  TransportInsecureConfig,
  Url,
  type TransportInsecure,
} from '@leyyo/core';
import type { MqttOptions } from '@leyyo/mqtt';
import { FQN } from '../leyyo/namespace.ts';

/** The FQN of `MqttJsConfig`, its token in `.configure(...)`. */
export const MQTT_JS_CONFIG = FQN.of('MqttJsConfig');

/** The MQTT version of a connection: 3 (3.1), 4 (3.1.1) or 5 (the default). */
export type MqttJsProtocolVersion = 3 | 4 | 5;

/**
 * The options of an MQTT.js connection. TLS (`ca`, `cert`, `key`), the last will, the reconnect
 * and the other options of MQTT.js go to `.native(...)`.
 */
export interface MqttJsOptions extends MqttOptions {
  /**
   * The server: `mqtts://host:8883` or `wss://`; `mqtt://` and `ws://` on loopback only, or with
   * `insecure`. A secret in the config.
   */
  readonly url: string;
  /** The user name. */
  readonly username?: string | undefined;
  /** The password of `username`. */
  readonly password?: string | undefined;
  /** The client id; a random one by default. */
  readonly clientId?: string | undefined;
  /** 3 (3.1), 4 (3.1.1) or 5; 5 by default. */
  readonly protocolVersion?: MqttJsProtocolVersion | undefined;
  /** How long the connection stays alive without packets; 60 by default, 0 for ever. */
  readonly keepaliveSeconds?: number | undefined;
  /** Whether the server forgets the session when the client disconnects; true by default. */
  readonly clean?: boolean | undefined;
  /**
   * How long the server keeps a persistent session (`clean: false`) after the connection closes,
   * on MQTT 5 (the Session Expiry Interval of the CONNECT); one day (86 400) by default. MQTT 5
   * ends a session without it when the connection closes, so a persistent session needs it.
   * `properties.sessionExpiryInterval` of `.native(...)` is used when this is not set. Unused on
   * MQTT 3.1.1 and with `clean: true`.
   */
  readonly sessionExpirySeconds?: number | undefined;
  /** How long the first connect may take; 30 000 by default. */
  readonly connectTimeoutMs?: number | undefined;
  /** The wait between two reconnects; 1000 by default, 0 for none. */
  readonly reconnectPeriodMs?: number | undefined;
  /**
   * The largest packet the server takes, in bytes (header, topic, properties and payload); none by
   * default. A larger message fails with `MqttMessageTooLargeError` before it is sent. An MQTT 5
   * server announces its limit, and the smaller of the two holds; on MQTT 3.1.1 a server cannot,
   * and closes the connection instead, so set it there (`maxPacketBytes` of `@leyyo/mqtt-aedes`,
   * `max_packet_size` of Mosquitto).
   */
  readonly maxPacketBytes?: number | undefined;
  /** A SOCKS proxy, `socks5://host:1080`; none by default. */
  readonly socksProxy?: string | undefined;
  /**
   * The exception from the transport policy of `@leyyo/core` (common-1660): off loopback the
   * `url` must be `mqtts://` or `wss://` with the certificate verified unless the connection has
   * `insecure: { reason }`, which lets `mqtt://`, `ws://` or `rejectUnauthorized: false` through.
   * The reason is required in `staging` and `production`.
   */
  readonly insecure?: TransportInsecure | undefined;
}

/**
 * The config of an MQTT.js connection, `MQTT_JS_*`, read only when a connection uses it
 * (`.configure(MQTT_JS_CONFIG)`). MQTT.js reads one environment variable of its own,
 * `MQTTJS_SOCKS_PROXY`; it is the alias of `MQTT_JS_SOCKS_PROXY`.
 */
@Config(MQTT_JS_CONFIG, { prefix: 'MQTT_JS', onDemand: true })
export class MqttJsConfig implements MqttJsOptions {
  /**
   * `MQTT_JS_URL`: the server, `mqtt://`, `mqtts://`, `ws://` or `wss://` with host and port. A
   * secret: it may carry the user and the password (`mqtts://user:pass@host`).
   */
  @Field('leyyo.core.PlainText')
  @Url({ protocols: ['mqtt', 'mqtts', 'ws', 'wss'] })
  @Secret()
  @Sealed()
  url!: string;
  /** `MQTT_JS_USERNAME`: the user name. */
  @Field('leyyo.core.PlainText | undefined')
  @Sealed()
  username: string | undefined;
  /** `MQTT_JS_PASSWORD`: the password of the user. */
  @Field('leyyo.core.PlainText | undefined')
  @Secret()
  @Sealed()
  password: string | undefined;
  /** `MQTT_JS_CLIENT_ID`: the client id; a random one by default. */
  @Field('leyyo.core.PlainText | undefined')
  @Sealed()
  clientId: string | undefined;
  /** `MQTT_JS_PROTOCOL_VERSION`: 3, 4 or 5; 5 by default. */
  @Field('leyyo.core.Integer | undefined')
  @Sealed()
  protocolVersion: MqttJsProtocolVersion | undefined;
  /** `MQTT_JS_KEEPALIVE_SECONDS`: how long the connection stays alive without packets. */
  @Field('leyyo.core.Integer | undefined')
  keepaliveSeconds: number | undefined;
  /** `MQTT_JS_CLEAN`: whether the server forgets the session on disconnect; true by default. */
  @Field('boolean | undefined')
  @Sealed()
  clean: boolean | undefined;
  /**
   * `MQTT_JS_SESSION_EXPIRY_SECONDS`: how long the server keeps a persistent session after the
   * connection closes (MQTT 5); one day (86 400) by default. Read at every connect.
   */
  @Field('leyyo.core.Integer | undefined')
  sessionExpirySeconds: number | undefined;
  /** `MQTT_JS_CONNECT_TIMEOUT_MS`: how long the first connect may take. */
  @Field('leyyo.core.Integer | undefined')
  connectTimeoutMs: number | undefined;
  /** `MQTT_JS_RECONNECT_PERIOD_MS`: the wait between two reconnects, 0 for none. */
  @Field('leyyo.core.Integer | undefined')
  reconnectPeriodMs: number | undefined;
  /**
   * `MQTT_JS_MAX_PACKET_BYTES`: the largest packet the server takes; for a server on MQTT 3.1.1,
   * which cannot announce it. Read at every publish.
   */
  @Field('leyyo.core.Integer | undefined')
  maxPacketBytes: number | undefined;
  /** `MQTT_JS_SOCKS_PROXY`, or `MQTTJS_SOCKS_PROXY`: a SOCKS proxy. */
  @Field('leyyo.core.PlainText | undefined')
  @Alias('MQTTJS_SOCKS_PROXY')
  @Sealed()
  socksProxy: string | undefined;
  /** `MQTT_JS_PREFIX`: a first segment before every topic on the wire. */
  @Field('leyyo.core.PlainText | undefined')
  @Sealed()
  prefix: string | undefined;
  /**
   * `MQTT_JS_IS_BAGGAGE_TRUSTED`: whether received baggage enters the context. The transport's own
   * setting wins; without one `PROPAGATION_TRUSTED_KINDS` of `@leyyo/core` decides (none by default).
   */
  @Field('boolean | undefined')
  isBaggageTrusted: boolean | undefined;
  /** `MQTT_JS_HANDLER_TIMEOUT_MS`: how long a handler may take with one message; 60 000 by default. */
  @Field('leyyo.core.Integer | undefined')
  handlerTimeoutMs: number | undefined;
  /** `MQTT_JS_HANDLER_GRACE_MS`: how long a timed-out handler may take to end; 5 % of the timeout (at least 1000) by default. */
  @Field('leyyo.core.Integer | undefined')
  handlerGraceMs: number | undefined;
  /** `MQTT_JS_CALL_TIMEOUT_MS`: the longest one call of the connection may take; 120 000 by default, 0 turns it off. */
  @Field('leyyo.core.Integer | undefined')
  callTimeoutMs: number | undefined;
  /** `MQTT_JS_MAX_PENDING`: the most messages one subscriber holds; 1000 by default. */
  @Field('leyyo.core.Integer | undefined')
  maxPending: number | undefined;
  /**
   * `MQTT_JS_RETIRED_FILTERS`: the filters an earlier deploy subscribed that this one no longer has, as
   * they went to the server (`$share/<group>/<prefix>/...`), separated by `;`; unsubscribed when
   * a persistent session opens.
   */
  @Field('List<leyyo.core.PlainText> | undefined')
  retiredFilters: string[] | undefined;
  /**
   * `MQTT_JS_EAGER`: the connection opens at start also without subscribers; off when missing (it
   * opens on its first publish). `MQTT_EAGER` wins over it.
   */
  @Field('boolean | undefined')
  eager: boolean | undefined;
  /**
   * `MQTT_JS_LISTENERS`: `off` holds its subscribers back at start until
   * `mqttSubscribers.start(...)`; on when missing. `MQTT_LISTENERS` wins over it.
   */
  @Field('boolean | undefined')
  listeners: boolean | undefined;
  /** `MQTT_JS_INSECURE_REASON`: the exception from the transport policy, with its reason. */
  @Field(TransportInsecureConfig)
  @Sealed()
  insecure!: TransportInsecureConfig;
}
