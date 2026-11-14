import { DeveloperError, logger, type HookSet } from '@leyyo/core';
import {
  MqttBase,
  MqttMessageTooLargeError,
  MqttPublishRefusedError,
  MqttSetup,
  MqttSubscriptionRefusedError,
  MqttUnavailableError,
  type MqttSettings,
  type MqttWireFilter,
  type MqttWireOutgoing,
  type MqttHook,
} from '@leyyo/mqtt';
import {
  connect,
  ErrorWithReasonCode,
  ErrorWithSubackPacket,
  type IClientOptions,
  type IPublishPacket,
  type MqttClient,
} from 'mqtt';
import { MqttJsConfig, type MqttJsOptions } from './config/js.config.ts';

/** The library's own options of `.native(...)`: TLS, the last will, reconnects, properties. */
export type MqttJsNative = IClientOptions;

/**
 * The setup of `MqttJs`: `.configure(...)`, `.native(...)` with the client options of MQTT.js (the
 * server and the settings of the options win), `.attach()`.
 */
export class MqttJsSetup extends MqttSetup<MqttJs, MqttJsOptions, MqttJsOptions, MqttJsNative> {}

const log = logger.named('leyyo.mqtt.js');

/** The options of MQTT.js that the URL gives; `.native(...)` cannot set them. */
const URL_KEYS: readonly string[] = ['host', 'hostname', 'port', 'protocol', 'path', 'servers'];

/** The reason code of a refused subscription in a SUBACK. */
const REFUSED = 0x80;

/** The user properties of a packet as text, names in lower case. */
function headersOf(packet: IPublishPacket): Record<string, string> {
  const headers: Record<string, string> = {};
  for (const [key, value] of Object.entries(packet.properties?.userProperties ?? {})) {
    // A name sent twice comes as a list; the last value wins.
    headers[key.toLowerCase()] = Array.isArray(value) ? (value.at(-1) ?? '') : value;
  }
  return headers;
}

/**
 * An MQTT connection through MQTT.js, on MQTT 5 by default:
 * `MqttJs.create().configure(MQTT_JS_CONFIG).attach()` reads `MQTT_JS_*`,
 * `.configure({ url: 'mqtts://broker:8883', clientId })` takes the options. The client reconnects
 * and subscribes again on its own; a message is acknowledged once its handlers ran, one message of
 * the connection at a time.
 */
export class MqttJs extends MqttBase<MqttClient, MqttJsOptions> {
  private readonly _library: MqttJsNative;
  private _client: MqttClient | undefined;
  private _limitBytes: number | undefined;

  /** The setup of an MQTT.js connection. */
  static create(name?: string): MqttJsSetup {
    return new MqttJsSetup(
      name,
      (settings, n, library, hooks) => new MqttJs(n, settings, library, hooks),
      MqttJsConfig,
    );
  }

  protected constructor(
    name: string,
    settings: MqttSettings<MqttJsOptions, MqttJsOptions>,
    library: MqttJsNative | undefined,
    hooks: HookSet<MqttHook> | undefined,
  ) {
    super('js', name, settings, library, hooks);
    this._library = library ?? {};
  }

  /**
   * The client of MQTT.js.
   * @throws {DeveloperError} `leyyo.mqtt.not-open` before `connect`.
   */
  get native(): MqttClient {
    return this._ready();
  }

  /** Whether the client is connected. */
  get isConnected(): boolean {
    return this._client?.connected === true;
  }

  /** Whether the connection speaks MQTT 5. */
  get hasProperties(): boolean {
    return (this.resolved().protocolVersion ?? this._library.protocolVersion ?? 5) === 5;
  }

  /**
   * Connects; fails when the first attempt fails, and reconnects on its own afterwards. The URL and
   * the settings of the options win over those of `.native(...)`.
   * @throws {DeveloperError} `leyyo.mqtt.js.invalid-protocol-version` for a version other than 3, 4
   * or 5.
   * @throws {MqttUnavailableError} When the first attempt fails.
   */
  protected async open(): Promise<void> {
    const { url, ...rest } = this.resolved();
    const version = rest.protocolVersion;
    if (version !== undefined && ![3, 4, 5].includes(version)) {
      throw new DeveloperError(
        'leyyo.mqtt.js.invalid-protocol-version',
        `The MQTT protocol version ${String(version)} of MQTT ${this.name} must be 3, 4 or 5`,
        {
          mqtt: this.name,
          protocolVersion: version,
          hint: 'MQTT.js speaks 3 (MQTT 3.1), 4 (MQTT 3.1.1) and 5 (MQTT 5, with headers).',
          fix: 'Set protocolVersion: 5 (MQTT_JS_PROTOCOL_VERSION=5), or 4 for a server without MQTT 5; leave it out for 5.',
        },
      );
    }
    const own = {
      username: rest.username,
      password: rest.password,
      clientId: rest.clientId,
      protocolVersion: version,
      keepalive: rest.keepaliveSeconds,
      clean: rest.clean,
      connectTimeout: rest.connectTimeoutMs,
      reconnectPeriod: rest.reconnectPeriodMs,
      socksProxy: rest.socksProxy,
    };
    const given = this.definedOf(own) as IClientOptions;
    // MQTT.js lets its options win over the URL, so the server's parts of `.native(...)` are left out.
    const library = this.nativeWithout(this._library, [
      ...Object.keys(given),
      ...URL_KEYS,
    ]) as IClientOptions;
    // A client that lost its connection may still be reconnecting: it is ended first, so there is
    // never a second client (two sessions with one client id throw each other out).
    const isReplacing = this._client !== undefined;
    if (isReplacing) {
      await this.disconnect();
    }
    const client = connect(url, { protocolVersion: 5, ...library, ...given });
    client.handleMessage = (packet, done) => {
      void this.receive({
        topic: packet.topic,
        payload: Buffer.isBuffer(packet.payload) ? packet.payload : Buffer.from(packet.payload),
        qos: packet.qos,
        isRetained: packet.retain,
        isDuplicate: packet.dup,
        headers: headersOf(packet),
        ...this._idsOf(packet),
      }).then(() => {
        done();
      });
    };
    let failure: unknown;
    client.on('error', (e) => {
      failure = e;
      log.warn('an MQTT client failed', e, { mqtt: this.name });
    });
    client.on('connect', (connack) => {
      // The largest packet the server takes, when it says (MQTT 5).
      this._limitBytes = connack.properties?.maximumPacketSize;
    });
    await new Promise<void>((resolve, reject) => {
      const onConnect = (): void => {
        client.off('close', onClose);
        resolve();
      };
      const onClose = (): void => {
        client.off('connect', onConnect);
        client.end(true);
        const params = { mqtt: this.name, op: 'connect' };
        reject(
          failure === undefined
            ? new MqttUnavailableError(params)
            : MqttUnavailableError.from(failure, params),
        );
      };
      client.once('connect', onConnect);
      client.once('close', onClose);
    });
    this._client = client;
    if (isReplacing) {
      // A new client: the server knows the subscriptions only when it kept the session.
      await this.resubscribe();
    }
  }

  protected async disconnect(): Promise<void> {
    const client = this._client;
    this._client = undefined;
    await client?.endAsync();
  }

  protected sendPing(): Promise<void> {
    return Promise.resolve();
  }

  protected async send(topic: string, message: MqttWireOutgoing): Promise<void> {
    const client = this._ready();
    const limitBytes = this._limitBytes;
    const bytes = message.payload.byteLength;
    if (limitBytes !== undefined && bytes > limitBytes) {
      throw new MqttMessageTooLargeError({ mqtt: this.name, bytes, limitBytes });
    }
    try {
      await client.publishAsync(topic, message.payload, {
        qos: message.qos,
        retain: message.retain,
        ...(this.hasProperties
          ? {
              properties: {
                contentType: message.contentType,
                // An empty list of user properties is a malformed packet for some servers.
                ...(Object.keys(message.headers).length === 0
                  ? {}
                  : { userProperties: message.headers }),
              },
            }
          : {}),
      });
    } catch (e) {
      // MQTT.js fails the call with the reason code of a refused PUBACK (MQTT 5).
      if (e instanceof ErrorWithReasonCode && e.code >= REFUSED) {
        throw MqttPublishRefusedError.from(e, {
          mqtt: this.name,
          reasonCode: e.code,
          $sensitive: { topic },
        });
      }
      throw e;
    }
  }

  protected async subscribeWire(filters: readonly MqttWireFilter[], id: number): Promise<void> {
    const params = { mqtt: this.name, filter: filters.map((f) => f.filter).join(', ') };
    let grants: { readonly qos: number }[];
    try {
      grants = await this._ready().subscribeAsync(
        Object.fromEntries(filters.map((f) => [f.filter, { qos: f.qos }])),
        this.hasProperties ? { properties: { subscriptionIdentifier: id } } : {},
      );
    } catch (e) {
      // MQTT.js fails the call with the SUBACK when the server refused a filter.
      if (e instanceof ErrorWithSubackPacket && e.packet.granted.some((g) => this._isRefused(g))) {
        throw MqttSubscriptionRefusedError.from(e, params);
      }
      throw e;
    }
    if (grants.some((g) => this._isRefused(g.qos))) {
      throw new MqttSubscriptionRefusedError(params);
    }
  }

  protected async unsubscribeWire(filters: readonly MqttWireFilter[]): Promise<void> {
    await this._ready().unsubscribeAsync(filters.map((f) => f.filter));
  }

  /** The subscription identifiers of a received packet, on MQTT 5. */
  private _idsOf(packet: IPublishPacket): { subscriptionIds?: readonly number[] } {
    const given = packet.properties?.subscriptionIdentifier;
    if (given === undefined) {
      return {};
    }
    return { subscriptionIds: Array.isArray(given) ? given : [given] };
  }

  private _isRefused(granted: number | object): boolean {
    return typeof granted === 'number' && granted >= REFUSED;
  }

  private _ready(): MqttClient {
    if (this._client === undefined) {
      throw new DeveloperError(
        'leyyo.mqtt.not-open',
        `The MQTT.js client of MQTT ${this.name} exists once it is connected`,
        {
          mqtt: this.name,
          hint: 'The client is created when the connection opens at bootstrap, so native has nothing before.',
          fix: `Read mqtts.get('${this.name}').native after bootstrap (e.g. in a handler), not in a constructor or at import.`,
        },
      );
    }
    return this._client;
  }
}
