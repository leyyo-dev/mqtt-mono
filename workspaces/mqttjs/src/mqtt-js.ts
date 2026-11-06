import { config, DeveloperError, logger } from '@leyyo/core';
import {
  Mqtt,
  MqttMessageTooLargeError,
  MqttPublishRefusedError,
  MqttSetup,
  MqttSubscriptionRefusedError,
  MqttUnavailableError,
  type MqttSetupOptions,
  type MqttWireFilter,
  type MqttWireOutgoing,
} from '@leyyo/mqtt';
import {
  connect,
  ErrorWithReasonCode,
  ErrorWithSubackPacket,
  type IClientOptions,
  type IPublishPacket,
  type MqttClient,
} from 'mqtt';
import { MqttJsConfig } from './config/mqtt-js.config.ts';

/** Options of `.mqttjs(...)`: the client options of MQTT.js and the URL of the server. */
export type MqttJsOptions = IClientOptions & {
  /** `mqtt://host:1883`, `mqtts://`, `ws://` or `wss://`; `MQTT_URL` when left out. */
  readonly url?: string;
};

/** Options an MQTT.js setup collects, by setup method. */
export interface MqttJsSetupOptions extends MqttSetupOptions {
  readonly mqttjs?: MqttJsOptions;
}

/** The setup of `MqttJs`: `.mqttjs(...)`, `.mqtt(...)`, `.attach()`. */
export class MqttJsSetup extends MqttSetup<MqttJs, MqttJsSetupOptions> {
  /**
   * The options of MQTT.js (`clientId`, `clean`, `keepalive`, `will`, `protocolVersion`, TLS,
   * reconnects), passed through, and the URL of the server.
   */
  mqttjs(options: MqttJsOptions): this {
    return this.set('mqttjs', options);
  }
}

const log = logger.named('leyyo.mqtt.mqttjs');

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
 * `MqttJs.create('devices').mqttjs({ url: 'mqtts://broker:8883', clientId }).attach()`. Without a
 * URL in code it reads `MQTT_URL` (and `MQTT_USERNAME`, `MQTT_PASSWORD`) when it connects. The
 * client reconnects and subscribes again on its own; a message is acknowledged once its handlers
 * ran, one message of the connection at a time.
 */
export class MqttJs extends Mqtt<MqttClient> {
  private readonly _options: MqttJsOptions;
  private _client: MqttClient | undefined;
  private _limitBytes: number | undefined;

  /** The setup of an MQTT.js connection. */
  static create(name?: string): MqttJsSetup {
    return new MqttJsSetup(name, (o, n) => new MqttJs(n, o));
  }

  protected constructor(name: string | undefined, options: Readonly<MqttJsSetupOptions>) {
    super('mqttjs', name, options.mqtt);
    this._options = options.mqttjs ?? {};
  }

  /**
   * The client of MQTT.js.
   * @throws {DeveloperError} `leyyo.mqtt.mqttjs.not-connected` before `connect`.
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
    return (this._options.protocolVersion ?? 5) === 5;
  }

  /**
   * Connects; fails when the first attempt fails, and reconnects on its own afterwards. Without a
   * URL in code it reads `MQTT_URL`, `MQTT_USERNAME` and `MQTT_PASSWORD`.
   * @throws {DeveloperError} `leyyo.mqtt.mqttjs.missing-url` when neither the code nor `MQTT_URL`
   * gives the server.
   */
  async connect(): Promise<void> {
    if (this.isConnected) {
      return;
    }
    const { url: given, ...options } = this._options;
    // The section is read only when the code gives no URL, so a connection set up in code needs no
    // MQTT_* keys; its credentials then come from the code too.
    const section = given === undefined ? config.get(MqttJsConfig) : undefined;
    const url = given ?? section?.url;
    if (url === undefined) {
      throw new DeveloperError(
        'leyyo.mqtt.mqttjs.missing-url',
        'Give the MQTT server in .mqttjs({ url }) or MQTT_URL',
        { mqtt: this.name },
      );
    }
    const client = connect(url, {
      protocolVersion: 5,
      ...(section?.username === undefined ? {} : { username: section.username }),
      ...(section?.password === undefined ? {} : { password: section.password }),
      ...options,
    });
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
        'leyyo.mqtt.mqttjs.not-connected',
        'The MQTT.js client exists once it is connected',
        { mqtt: this.name },
      );
    }
    return this._client;
  }
}
