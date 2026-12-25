import {
  DeveloperError,
  logger,
  transportPolicy,
  type HookSet,
  type TransportTls,
} from '@leyyo/core';
import { AsyncLocalStorage } from 'node:async_hooks';
import { randomUUID } from 'node:crypto';
import {
  MqttAuthenticationError,
  MqttBase,
  type MqttErrorClass,
  MqttMessageTooLargeError,
  MqttPublishRefusedError,
  MqttQuotaError,
  MqttSetup,
  MqttSubscriptionRefusedError,
  MqttUnavailableError,
  type MqttSettings,
  publishBytesOf,
  type MqttWireFilter,
  type MqttWireOutgoing,
  type MqttHook,
} from '@leyyo/mqtt';
import type {
  ErrorWithReasonCode,
  IClientOptions,
  IClientPublishOptions,
  IClientSubscribeOptions,
  IPublishPacket,
  MqttClient,
} from 'mqtt';
import { MqttJsConfig, type MqttJsOptions } from './config/js.config.ts';
import { mqttJsLibrary } from './mqtt-js-library.ts';

/** The library's own options of `.native(...)`: TLS, the last will, reconnects, properties. */
export type MqttJsNative = IClientOptions;

/**
 * The setup of `MqttJs`: `.configure(...)`, `.native(...)` with the client options of MQTT.js (the
 * server and the settings of the options win), `.attach()`.
 */
export class MqttJsSetup extends MqttSetup<MqttJs, MqttJsOptions, MqttJsOptions, MqttJsNative> {}

const log = logger.named('leyyo.mqtt.MqttJs');

/** The options of MQTT.js that the URL gives; `.native(...)` cannot set them. */
const URL_KEYS: readonly string[] = ['host', 'hostname', 'port', 'protocol', 'path', 'servers'];

/**
 * How long the server keeps a persistent session after the connection closes, on MQTT 5, when
 * neither the options nor `.native(...)` say: one day.
 */
const SESSION_EXPIRY_SECONDS = 86_400;

/**
 * How many connections in a row may close on the same stored message, sent again and never
 * acknowledged, before it is given up. MQTT.js sends the stored messages one at a time after a
 * CONNACK, so the message that was out when the connection closed is the one the server closes on.
 */
const MAX_REDELIVERIES = 5;
/**
 * How long the server must have closed on it before that. A server whose own store is away for a
 * moment closes on a good message too, and a fast reconnect reaches the count within a second.
 */
const KEEP_SUSPECT_MS = 120_000;
/** The error MQTT.js fails the publish of a removed message with. */
const REMOVED = 'Message removed';

/** The reason code of a refused subscription in a SUBACK. */
const REFUSED = 0x80;
/** The reason code of a PUBACK or SUBACK refused for a quota of the server (MQTT 5). */
const QUOTA_EXCEEDED = 0x97;

/**
 * The CONNACK codes of refused credentials or grants: 4 (bad user name or password) and 5 (not
 * authorized) on MQTT 3.1.1; 0x86, 0x87 and 0x8C (bad user name or password, not authorized, bad
 * authentication method) on MQTT 5.
 */
const AUTH_CODES: ReadonlySet<number> = new Set([4, 5, 0x86, 0x87, 0x8c]);

/**
 * Whether an error is one of MQTT.js with a reason code; never before MQTT.js is loaded, when no
 * such error can exist.
 */
function isReasonCodeError(e: unknown): e is ErrorWithReasonCode {
  const library = mqttJsLibrary.loaded;
  return library !== undefined && e instanceof library.ErrorWithReasonCode;
}

/** Whether an error of MQTT.js is a CONNACK that refused the credentials or a grant. */
function isAuthRefusal(e: unknown): e is ErrorWithReasonCode {
  return isReasonCodeError(e) && AUTH_CODES.has(e.code);
}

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
 *
 * MQTT.js reads the next packet of a connection only once the running message is acknowledged, so
 * an acknowledgement for a call made by a handler of the same connection (a PUBACK, a SUBACK) would
 * come only after the handler ended. Such a call therefore resolves once MQTT.js took it: a QoS 1
 * or 2 publish once it is in the client's outgoing store (MQTT.js sends it again after a reconnect
 * until the server acknowledges it), a subscribe or unsubscribe once it is sent. A refusal that
 * comes later is logged as an error. Calls from anywhere else wait for the server as usual.
 * @see MQTT 3.1.1 / 5.0
 */
export class MqttJs extends MqttBase<MqttClient, MqttJsOptions> {
  private readonly _library: MqttJsNative;
  private _client: MqttClient | undefined;
  /** The largest packet the server takes, as it said (MQTT 5). */
  private _limitBytes: number | undefined;
  /** Set while a received message of this connection is handled; MQTT.js reads nothing meanwhile. */
  private readonly _handling = new AsyncLocalStorage<true>();
  /** The filter the health check unsubscribes from: no subscriber ever has it. */
  private readonly _pingFilter = `leyyo/ping/${randomUUID()}`;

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
    // Options given in code are checked at attach; a config section when it is read.
    if ('options' in settings) {
      this._checkTransport(settings.options);
    }
  }

  /**
   * The options of the config, checked by the transport policy when they are read.
   * @throws {DeveloperError} `leyyo.core.transport.refused`, `leyyo.core.transport.no-reason`.
   */
  protected override toOptions(values: MqttJsOptions): MqttJsOptions {
    this._checkTransport(values);
    return values;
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

  /**
   * Reports the connection to the transport policy of `@leyyo/core` (common-1660): off loopback it
   * goes over `mqtts://` or `wss://` with the certificate verified (the CONNECT sends the user and
   * the password as they are), unless it has an exception (`insecure`). The scheme of the URL
   * decides, since `.native(...)` cannot set the protocol; `rejectUnauthorized: false` of
   * `.native(...)` makes it unverified.
   * @throws {DeveloperError} `leyyo.core.transport.refused`, `leyyo.core.transport.no-reason`.
   */
  private _checkTransport(options: MqttJsOptions): void {
    const isTls = /^(mqtts|wss):/i.test(options.url.trim());
    const tls: TransportTls = !isTls
      ? 'none'
      : this._library.rejectUnauthorized === false
        ? 'unverified'
        : 'verified';
    transportPolicy.check({
      kind: 'mqtt',
      name: this.name,
      address: options.url,
      tls,
      hasCredentials:
        /^[a-z][a-z0-9+.-]*:\/\/[^/?#]*@/i.test(options.url) ||
        options.username !== undefined ||
        options.password !== undefined ||
        this._library.username !== undefined ||
        this._library.password !== undefined,
      insecure: options.insecure,
      setting:
        'MQTT_JS_URL (mqtts:// or wss://; a private CA: .native({ ca })), or MQTT_JS_INSECURE_REASON',
    });
  }

  /** Whether the connection speaks MQTT 5. */
  get hasProperties(): boolean {
    return (this.resolved().protocolVersion ?? this._library.protocolVersion ?? 5) === 5;
  }

  /** Whether it asks for a persistent session: `clean: false`, or the `clean` of `.native(...)`. */
  protected override hasPersistentSession(): boolean {
    return !(this.resolved().clean ?? this._library.clean ?? true);
  }

  /**
   * Connects; fails when the first attempt fails, and reconnects on its own afterwards. The URL and
   * the settings of the options win over those of `.native(...)`.
   * @throws {DeveloperError} `leyyo.mqtt.js.invalid-protocol-version` for a version other than 3, 4
   * or 5.
   * @throws {MqttUnavailableError} When the first attempt fails.
   */
  protected async open(signal?: AbortSignal): Promise<void> {
    signal?.throwIfAborted();
    const { url, ...rest } = this.resolved();
    const version = rest.protocolVersion;
    if (version !== undefined && ![3, 4, 5].includes(version)) {
      throw new DeveloperError(
        'leyyo.mqtt.js.invalid-protocol-version',
        `The MQTT protocol version ${String(version)} of MQTT ${this.name} must be 3, 4 or 5`,
        {
          connection: this.name,
          driver: this.tech,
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
    if (this._client !== undefined) {
      await this.disconnect(signal);
    }
    // Loaded on the first open: an application whose connection never opens never loads MQTT.js.
    const { connect } = await mqttJsLibrary.load();
    signal?.throwIfAborted();
    const client = connect(url, {
      protocolVersion: 5,
      ...library,
      ...given,
      ...this._sessionOf(rest, library),
    });
    client.handleMessage = (packet, done) => {
      // Every call the handlers make runs inside this context, so `send` and the subscriptions
      // know that their acknowledgement cannot be read before the handlers end.
      void this._handling
        .run(true, () =>
          this.receive({
            topic: packet.topic,
            payload: Buffer.isBuffer(packet.payload) ? packet.payload : Buffer.from(packet.payload),
            qos: packet.qos,
            isRetained: packet.retain,
            isDuplicate: packet.dup,
            headers: headersOf(packet),
            ...(packet.properties?.contentType === undefined
              ? {}
              : { contentType: packet.properties.contentType }),
            ...this._idsOf(packet),
          }),
        )
        .then(
          () => {
            done();
          },
          (e: unknown) => {
            // `receive` never rejects; should it, the packet is not acknowledged (the server sends
            // it again) and MQTT.js still takes the next one, instead of an unhandled rejection
            // and a client that waits for this packet forever.
            log.error('a message could not be handled', e, { mqtt: this.name });
            done(e instanceof Error ? e : undefined);
          },
        )
        .catch((e: unknown) => {
          log.warn('a message could not be acknowledged', e, { mqtt: this.name });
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
    this._watchRedelivery(client);
    await new Promise<void>((resolve, reject) => {
      const cleanup = (): void => {
        client.off('connect', onConnect);
        client.off('close', onClose);
        signal?.removeEventListener('abort', onAbort);
      };
      const onAbort = (): void => {
        cleanup();
        client.end(true);
        reject(
          new MqttUnavailableError({ connection: this.name, driver: this.tech, op: 'connect' }),
        );
      };
      const onConnect = (): void => {
        cleanup();
        resolve();
      };
      const onClose = (): void => {
        cleanup();
        client.end(true);
        const params = { connection: this.name, driver: this.tech, op: 'connect' };
        reject(
          failure === undefined
            ? new MqttUnavailableError(params)
            : isAuthRefusal(failure)
              ? MqttAuthenticationError.from(failure, { ...params, reasonCode: failure.code })
              : MqttUnavailableError.from(failure, params),
        );
      };
      client.once('connect', onConnect);
      client.once('close', onClose);
      signal?.addEventListener('abort', onAbort, { once: true });
    });
    if (signal?.aborted) {
      client.end(true);
      signal.throwIfAborted();
    }
    this._client = client;
    if (this.isReopening) {
      // A new client: the server knows the subscriptions only when it kept the session.
      await this.resubscribe();
    }
  }

  /**
   * Gives up a stored QoS 1 or 2 message the server closes the connection on (over its maximum
   * packet size, which MQTT 3.1.1 cannot announce, or not allowed): MQTT.js would send it again
   * after every reconnect, and the connection would never carry anything else. `connect` comes only
   * once every stored message was acknowledged, so what is sent between the CONNACK and it is sent
   * again. An outage never counts: without a CONNACK nothing is sent, and the time starts anew
   * after it. Until `KEEP_SUSPECT_MS` passed the message is kept, with one warning.
   */
  private _watchRedelivery(client: MqttClient): void {
    let isRedelivering = false;
    let sentId: number | undefined;
    let suspect: { readonly id: number; readonly sinceMs: number; closes: number } | undefined;
    client.on('packetreceive', (packet) => {
      if (packet.cmd === 'connack') {
        isRedelivering = true;
        sentId = undefined;
      } else if (
        (packet.cmd === 'puback' || packet.cmd === 'pubrec') &&
        packet.messageId === sentId
      ) {
        sentId = undefined;
      }
    });
    client.on('packetsend', (packet) => {
      if (isRedelivering && packet.cmd === 'publish' && packet.qos > 0) {
        sentId = packet.messageId;
      }
    });
    client.on('connect', () => {
      isRedelivering = false;
      suspect = undefined;
    });
    client.on('close', () => {
      const wasAccepted = isRedelivering;
      const id = sentId;
      isRedelivering = false;
      sentId = undefined;
      if (!wasAccepted) {
        suspect = undefined;
        return;
      }
      if (id === undefined) {
        return;
      }
      if (suspect?.id !== id) {
        suspect = { id, sinceMs: performance.now(), closes: 0 };
      }
      const { closes } = suspect;
      suspect.closes = closes + 1;
      if (closes + 1 === MAX_REDELIVERIES) {
        this._warnSuspect(id);
      }
      if (
        closes + 1 >= MAX_REDELIVERIES &&
        performance.now() - suspect.sinceMs >= KEEP_SUSPECT_MS
      ) {
        suspect = undefined;
        // After every listener of this event: MQTT.js still reads its store in one of them.
        queueMicrotask(() => {
          this._giveUp(client, id, closes + 1);
        });
      }
    });
  }

  /** Tells of a message that keeps the later ones waiting. */
  private _warnSuspect(messageId: number): void {
    log.warn('the MQTT server closes the connection each time a message is sent; it is kept', {
      mqtt: this.name,
      messageId,
      closes: MAX_REDELIVERIES,
      keepMs: KEEP_SUSPECT_MS,
      hint: 'The store of the server is away, or the message is over its maximum packet size or on a topic it does not allow; the messages behind it wait.',
    });
  }

  /** Takes a message out of the outgoing store; its publish, when still awaited, fails. */
  private _giveUp(client: MqttClient, messageId: number, closes: number): void {
    log.error(
      'an MQTT message was given up: the server closed the connection each time it was sent',
      undefined,
      {
        mqtt: this.name,
        messageId,
        closes,
        hint: 'The message is likely over the maximum packet size of the server, or its topic is not allowed.',
        fix: 'Set maxPacketBytes (MQTT_JS_MAX_PACKET_BYTES) to the limit of the server, so a larger message fails before it is sent.',
      },
    );
    client.removeOutgoingMessage(messageId);
  }

  /**
   * The CONNECT properties of a persistent session on MQTT 5: without a Session Expiry Interval
   * the server ends the session when the connection closes (MQTT 5 §3.1.2.11.2), so `clean: false`
   * would keep nothing. The options' `sessionExpirySeconds` wins, then the interval of
   * `.native(...)`, then one day. Nothing changes on MQTT 3.1.1 or with a clean session.
   */
  private _sessionOf(
    options: Omit<MqttJsOptions, 'url'>,
    library: IClientOptions,
  ): Pick<IClientOptions, 'properties'> {
    const isV5 = (options.protocolVersion ?? library.protocolVersion ?? 5) === 5;
    const isClean = options.clean ?? library.clean ?? true;
    if (!isV5 || isClean) {
      return {};
    }
    const interval =
      options.sessionExpirySeconds ??
      library.properties?.sessionExpiryInterval ??
      SESSION_EXPIRY_SECONDS;
    return { properties: { ...library.properties, sessionExpiryInterval: interval } };
  }

  protected async disconnect(signal?: AbortSignal): Promise<void> {
    const client = this._client;
    this._client = undefined;
    if (client === undefined) {
      return;
    }
    // The caller bounds the close (`callTimeoutMs`, a shutdown budget); without a signal it waits.
    await this._drainOutgoing(client, signal);
    if (signal?.aborted === true || !client.connected) {
      await client.endAsync(true);
      return;
    }
    // A graceful MQTT.js end cannot be upgraded by calling end(true) a second time.
    const destroy = (): void => {
      client.stream.destroy();
    };
    signal?.addEventListener('abort', destroy, { once: true });
    try {
      await client.endAsync();
    } finally {
      signal?.removeEventListener('abort', destroy);
    }
  }

  private async _drainOutgoing(client: MqttClient, signal?: AbortSignal): Promise<void> {
    if (
      signal?.aborted === true ||
      !client.connected ||
      Object.keys(client.outgoing).length === 0
    ) {
      return;
    }
    // Inspect outgoing after MQTT.js has handled the packet. Its outgoingEmpty event only
    // fires once a graceful end has started, which would prevent switching to a forced end.
    const { promise, resolve } = Promise.withResolvers<undefined>();
    const finish = (): void => {
      resolve(undefined);
    };
    const check = (): void => {
      queueMicrotask(() => {
        if (Object.keys(client.outgoing).length === 0) {
          finish();
        }
      });
    };
    client.on('packetreceive', check);
    client.once('close', finish);
    signal?.addEventListener('abort', finish, { once: true });
    try {
      await promise;
    } finally {
      client.off('packetreceive', check);
      client.off('close', finish);
      signal?.removeEventListener('abort', finish);
    }
  }

  /**
   * The health check's question: an UNSUBSCRIBE of a filter no subscriber has, answered with an
   * UNSUBACK (MQTT 3.1.1 §3.10.4, MQTT 5 with "no subscription existed"); it changes nothing on the
   * server. From a handler of this connection MQTT.js reads no UNSUBACK until the handler ends, so
   * there the check ends once the packet is sent.
   */
  protected async sendPing(): Promise<void> {
    const client = this._ready();
    if (this._isHandling()) {
      await this._sent(
        (done) =>
          client.unsubscribe(this._pingFilter, (e) => {
            done(e, undefined);
          }),
        (e) => e,
      );
      return;
    }
    await client.unsubscribeAsync(this._pingFilter);
  }

  /** A CONNACK that refused the credentials or a grant is `MqttAuthenticationError`. */
  protected override errorClassOf(e: unknown): MqttErrorClass | undefined {
    return isAuthRefusal(e) ? MqttAuthenticationError : undefined;
  }

  protected async send(topic: string, message: MqttWireOutgoing): Promise<void> {
    const client = this._ready();
    const limitBytes = this._packetLimit();
    const bytes = publishBytesOf(topic, message, this.hasProperties);
    if (limitBytes !== undefined && bytes > limitBytes) {
      throw new MqttMessageTooLargeError({
        connection: this.name,
        driver: this.tech,
        bytes,
        limitBytes,
      });
    }
    const options: IClientPublishOptions = {
      qos: message.qos,
      retain: message.retain,
      ...(this.hasProperties
        ? {
            properties: {
              contentType: message.contentType,
              // From the deadline of the message: the server drops it past that.
              ...(message.expirySeconds === undefined
                ? {}
                : { messageExpiryInterval: message.expirySeconds }),
              // An empty list of user properties is a malformed packet for some servers.
              ...(Object.keys(message.headers).length === 0
                ? {}
                : { userProperties: message.headers }),
            },
          }
        : {}),
    };
    // mqtt.js takes a Buffer; a view over the same bytes, without a copy.
    const payload = Buffer.isBuffer(message.payload)
      ? message.payload
      : Buffer.from(message.payload.buffer, message.payload.byteOffset, message.payload.byteLength);
    try {
      await (message.qos > 0 && this._isHandling()
        ? this._publishTaken(client, topic, payload, options)
        : client.publishAsync(topic, payload, options));
    } catch (e) {
      throw e instanceof Error ? this._publishError(e, topic) : e;
    }
  }

  /** The largest packet to send: the smaller of the server's limit and `maxPacketBytes`. */
  private _packetLimit(): number | undefined {
    const limits = [this._limitBytes, this.resolved().maxPacketBytes].filter(
      (l) => l !== undefined,
    );
    return limits.length === 0 ? undefined : Math.min(...limits);
  }

  protected async subscribeWire(filters: readonly MqttWireFilter[], id: number): Promise<void> {
    const params = {
      connection: this.name,
      driver: this.tech,
      filter: filters.map((f) => f.filter).join(', '),
    };
    const client = this._ready();
    const map = Object.fromEntries(filters.map((f) => [f.filter, { qos: f.qos }]));
    const options: Partial<IClientSubscribeOptions> = this.hasProperties
      ? { properties: { subscriptionIdentifier: id } }
      : {};
    if (this._isHandling()) {
      await this._sent<readonly { readonly qos: number }[]>(
        (done) =>
          client.subscribe(map, options, (e, grants) => {
            done(e, grants);
          }),
        (e, grants) => this._subscribeError(e, grants, params),
      );
      return;
    }
    let grants: { readonly qos: number }[];
    try {
      grants = await client.subscribeAsync(map, options);
    } catch (e) {
      throw e instanceof Error ? this._subscribeError(e, undefined, params) : e;
    }
    const refused = this._subscribeError(undefined, grants, params);
    if (refused !== undefined) {
      throw refused;
    }
  }

  protected async unsubscribeWire(filters: readonly MqttWireFilter[]): Promise<void> {
    const client = this._ready();
    const list = filters.map((f) => f.filter);
    if (this._isHandling()) {
      await this._sent(
        (done) =>
          client.unsubscribe(list, (e) => {
            done(e, undefined);
          }),
        (e) => e,
      );
      return;
    }
    await client.unsubscribeAsync(list);
  }

  /** Whether the caller runs inside the handling of a message this connection received. */
  private _isHandling(): boolean {
    return this._handling.getStore() === true;
  }

  /**
   * Publishes with QoS 1 or 2 and resolves once MQTT.js put the message into its outgoing store;
   * fails when MQTT.js fails it before. The acknowledgement comes after the running handler, and a
   * failure then is logged.
   */
  private _publishTaken(
    client: MqttClient,
    topic: string,
    payload: Buffer,
    options: IClientPublishOptions,
  ): Promise<void> {
    return new Promise<void>((resolve, reject) => {
      let isSettled = false;
      client.publish(
        topic,
        payload,
        {
          ...options,
          cbStorePut: () => {
            if (!isSettled) {
              isSettled = true;
              resolve();
            }
          },
        },
        // MQTT.js gives `null` for an acknowledged message.
        (given: Error | null | undefined) => {
          const e = given ?? undefined;
          if (!isSettled) {
            isSettled = true;
            if (e === undefined) {
              resolve();
            } else {
              reject(e);
            }
          } else if (e !== undefined) {
            log.error(
              'an MQTT message published by a handler was not acknowledged',
              this._publishError(e, topic),
              { mqtt: this.name },
            );
          }
        },
      );
    });
  }

  /**
   * Starts a subscribe or unsubscribe and resolves once it is sent: after the turn in which MQTT.js
   * reports an invalid filter or a closing client. `failureOf` turns the outcome into the error to
   * throw (before) or log (after), or `undefined` when it succeeded.
   */
  private _sent<T>(
    start: (done: (e: Error | null | undefined, value: T | undefined) => void) => void,
    failureOf: (e: Error | undefined, value: T | undefined) => Error | undefined,
  ): Promise<void> {
    return new Promise<void>((resolve, reject) => {
      let isSettled = false;
      start((e, value) => {
        const failure = failureOf(e ?? undefined, value);
        if (!isSettled) {
          isSettled = true;
          if (failure === undefined) {
            resolve();
          } else {
            reject(failure);
          }
        } else if (failure !== undefined) {
          log.error('an MQTT subscription changed by a handler failed', failure, {
            mqtt: this.name,
          });
        }
      });
      // MQTT.js reports an invalid filter in an immediate of its own, scheduled before this one.
      setImmediate(() => {
        if (!isSettled) {
          isSettled = true;
          resolve();
        }
      });
    });
  }

  /**
   * The error of a failed publish: a PUBACK (MQTT 5) refused for a quota as `MqttQuotaError` (it
   * does not mark the connection down), any other refused one, and a message given up (`_giveUp`),
   * as `MqttPublishRefusedError`.
   */
  private _publishError(e: Error, topic: string): Error {
    // MQTT.js fails the call with the reason code of a refused PUBACK (MQTT 5).
    if (isReasonCodeError(e) && e.code === QUOTA_EXCEEDED) {
      return MqttQuotaError.from(e, {
        connection: this.name,
        driver: this.tech,
        op: 'publish',
        reasonCode: e.code,
      });
    }
    if (isReasonCodeError(e) && e.code >= REFUSED) {
      return MqttPublishRefusedError.from(e, {
        connection: this.name,
        driver: this.tech,
        reasonCode: e.code,
        $sensitive: { topic },
      });
    }
    if (e.message === REMOVED) {
      return MqttPublishRefusedError.from(e, {
        connection: this.name,
        driver: this.tech,
        $sensitive: { topic },
      });
    }
    return e;
  }

  /**
   * The error of a subscribe: `MqttSubscriptionRefusedError` when the server refused a filter, the
   * library's error otherwise, `undefined` when every filter was granted.
   */
  private _subscribeError(
    e: Error | undefined,
    grants: readonly { readonly qos: number }[] | undefined,
    params: { readonly connection: string; readonly driver: string; readonly filter: string },
  ): Error | undefined {
    // MQTT.js fails the call with the SUBACK when the server refused a filter.
    const library = mqttJsLibrary.loaded;
    if (
      library !== undefined &&
      e instanceof library.ErrorWithSubackPacket &&
      e.packet.granted.some((g) => this._isRefused(g))
    ) {
      return e.packet.granted.includes(QUOTA_EXCEEDED)
        ? MqttQuotaError.from(e, { ...params, op: 'subscribe' })
        : MqttSubscriptionRefusedError.from(e, params);
    }
    if (e !== undefined) {
      return e;
    }
    if (grants?.some((g) => this._isRefused(g.qos)) === true) {
      return grants.some((g) => g.qos === QUOTA_EXCEEDED)
        ? new MqttQuotaError({ ...params, op: 'subscribe' })
        : new MqttSubscriptionRefusedError(params);
    }
    return undefined;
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
          connection: this.name,
          driver: this.tech,
          hint: 'The client is created when the connection opens: at bootstrap for a connection with subscribers or an eager one, else on its first publish.',
          fix: `Await mqtts.get('${this.name}').connect() before reading .native, read it after a publish, or open the connection at start with .configure({ eager: true }) (MQTT_EAGER=true).`,
        },
      );
    }
    return this._client;
  }
}
