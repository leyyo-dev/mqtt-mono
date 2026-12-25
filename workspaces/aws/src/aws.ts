import {
  DeveloperError,
  logger,
  transportPolicy,
  type HookSet,
  type TransportTls,
} from '@leyyo/core';
import { randomUUID } from 'node:crypto';
import {
  MqttAuthenticationError,
  MqttBase,
  MqttMessageTooLargeError,
  type MqttErrorClass,
  MqttPublishRefusedError,
  MqttQuotaError,
  MqttSetup,
  MqttSubscriptionRefusedError,
  MqttTimeoutError,
  MqttUnavailableError,
  type MqttQos,
  type MqttSettings,
  type MqttWireFilter,
  type MqttWireOutgoing,
  type MqttHook,
  publishBytesOf,
} from '@leyyo/mqtt';
import type * as AwsCrtModule from 'aws-crt';
import type { iot, mqtt5 } from 'aws-crt';
import { awsCrtLibrary } from './aws-crt-library.ts';
import { MqttAwsConfig, type MqttAwsConf, type MqttAwsOptions } from './config/aws.config.ts';

/**
 * The library's own options of `.native(...)`: the client config of aws-crt, usually built with
 * `awsCrt.iot.AwsIotMqtt5ClientConfigBuilder` (TLS from memory or PKCS#11, a custom authorizer, the
 * session behaviour, timeouts). Its host, port and connect properties come from the options.
 */
export type MqttAwsNative = Partial<mqtt5.Mqtt5ClientConfig>;

/**
 * The setup of `MqttAws`: `.configure(...)`, `.native(...)` with the client config of aws-crt (the
 * endpoint, the port, the auth and the connect properties of the options win), `.attach()`.
 */
export class MqttAwsSetup extends MqttSetup<MqttAws, MqttAwsOptions, MqttAwsConf, MqttAwsNative> {}

const log = logger.named('leyyo.mqtt.MqttAws');

/** The first reason code of a refusal in a PUBACK or SUBACK. */
const REFUSED = 0x80;
/** The `error_name` of aws-crt for an operation whose acknowledgement did not come in time. */
const TIMEOUT_NAME = /^AWS_ERROR_MQTT.*TIMEOUT/;

/**
 * The CONNACK reason codes of refused credentials or grants: bad user name or password (0x86), not
 * authorized (0x87), bad authentication method (0x8C).
 */
function authCodesOf(crt: typeof AwsCrtModule): ReadonlySet<number> {
  const codes = crt.mqtt5.ConnectReasonCode;
  return new Set([codes.BadUsernameOrPassword, codes.NotAuthorized, codes.BadAuthenticationMethod]);
}

/** The QoS of aws-crt for a QoS of Leyyo. */
function crtQosOf(crt: typeof AwsCrtModule, qos: MqttQos): mqtt5.QoS {
  const { QoS } = crt.mqtt5;
  return qos === 0 ? QoS.AtMostOnce : qos === 1 ? QoS.AtLeastOnce : QoS.ExactlyOnce;
}

/** The QoS of Leyyo for a QoS of aws-crt. */
function qosOf(qos: number): MqttQos {
  return qos === 0 || qos === 1 || qos === 2 ? qos : 1;
}

/** Whether a reason code of a PUBACK or SUBACK is a refusal. */
function isRefused(code: number): boolean {
  return code >= REFUSED;
}

/** How long a client is kept alive without packets, as AWS IoT allows (30 to 1200). */
const KEEP_ALIVE_SECONDS = 60;

/** The port of a plain MQTT server, for the auth `none`. */
const PLAIN_PORT = 1883;
/**
 * `ClientSessionBehavior.RejoinPostSuccess` (2) and `RejoinAlways` (3) of aws-crt: a persistent
 * session, by value, as aws-crt loads only on the first open.
 */
const REJOINING: ReadonlySet<number> = new Set([2, 3]);

/** The bytes of a received payload, whatever form aws-crt gives it in. */
function bufferOf(payload: mqtt5.Payload | undefined): Buffer {
  if (payload === undefined) {
    return Buffer.alloc(0);
  }
  if (typeof payload === 'string') {
    return Buffer.from(payload);
  }
  if (payload instanceof ArrayBuffer) {
    return Buffer.from(payload);
  }
  if (ArrayBuffer.isView(payload)) {
    return Buffer.from(payload.buffer, payload.byteOffset, payload.byteLength);
  }
  return Buffer.from(JSON.stringify(payload));
}

/**
 * An MQTT connection to AWS IoT Core through the MQTT 5 client of aws-crt:
 * `MqttAws.create().configure(MQTT_AWS_CONFIG).attach()` reads `MQTT_AWS_*` (the endpoint and,
 * for X.509, `MQTT_AWS_CERT_PATH` and `MQTT_AWS_KEY_PATH`; SigV4 over WebSocket without them),
 * `.configure({ endpoint, certPath, keyPath })` takes the options. With the auth `none` it works
 * with any MQTT 5 server, too. The client reconnects on its own; after a reconnect into a new
 * session (clean, the default) the subscribers are subscribed again. A QoS 1 message is
 * acknowledged once its handlers ran. AWS IoT has no QoS 2.
 * @see MQTT 3.1.1 / 5.0
 */
export class MqttAws extends MqttBase<mqtt5.Mqtt5Client, MqttAwsOptions, MqttAwsConf> {
  private readonly _library: MqttAwsNative;
  private _client: mqtt5.Mqtt5Client | undefined;
  /** aws-crt, loaded by the first open. */
  private _crt: typeof AwsCrtModule | undefined;
  private _isConnected = false;
  private _limitBytes: number | undefined;
  /** The filter the health check unsubscribes from: no subscriber ever has it. */
  private readonly _pingFilter = `leyyo/ping/${randomUUID()}`;

  /** The setup of an AWS IoT connection. */
  static create(name?: string): MqttAwsSetup {
    return new MqttAwsSetup(
      name,
      (settings, n, library, hooks) => new MqttAws(n, settings, library, hooks),
      MqttAwsConfig,
    );
  }

  protected constructor(
    name: string,
    settings: MqttSettings<MqttAwsOptions, MqttAwsConf>,
    library: MqttAwsNative | undefined,
    hooks: HookSet<MqttHook> | undefined,
  ) {
    super('aws', name, settings, library, hooks);
    this._library = library ?? {};
    // Options given in code are checked at attach; a config section when it is read.
    if ('options' in settings) {
      this._checkTransport(settings.options);
    }
  }

  /**
   * The client of aws-crt.
   * @throws {DeveloperError} `leyyo.mqtt.not-open` before `connect`.
   */
  get native(): mqtt5.Mqtt5Client {
    if (this._client === undefined) {
      throw this._notOpen();
    }
    return this._client;
  }

  /** Whether the client is connected. */
  get isConnected(): boolean {
    return this._isConnected;
  }

  /** Always: the client speaks MQTT 5 only. */
  readonly hasProperties = true;

  /**
   * Whether `.native(...)` asks to rejoin the session (`sessionBehavior` `RejoinPostSuccess` or
   * `RejoinAlways` of aws-crt, compared by value: aws-crt loads only on the first open).
   */
  protected override hasPersistentSession(): boolean {
    const behavior: number | undefined = this._library.sessionBehavior;
    return behavior !== undefined && REJOINING.has(behavior);
  }

  /** The options of a config: the same fields, without credentials as an object. */
  protected override toOptions(values: MqttAwsConf): MqttAwsOptions {
    this._checkTransport(values);
    return values;
  }

  /**
   * Connects; fails when the first attempt fails, and reconnects on its own afterwards. The client
   * config is built from the options, over the one of `.native(...)`.
   * @throws {DeveloperError} `leyyo.mqtt.aws.missing-key` for a certificate without its key or
   * the other way round, or the auth `x509` without them.
   * @throws {MqttUnavailableError} When the first attempt fails.
   */
  protected async open(signal?: AbortSignal): Promise<void> {
    signal?.throwIfAborted();
    // A client that lost its connection may still be trying to reconnect: it is ended first, so
    // there is never a second client (two sessions with one client id throw each other out).
    if (this._client !== undefined) {
      await this.disconnect(signal);
    }
    // Loaded on the first open: an application whose connection never opens never loads aws-crt.
    const crt = await awsCrtLibrary.load();
    signal?.throwIfAborted();
    this._crt = crt;
    const authCodes = authCodesOf(crt);
    const client = new crt.mqtt5.Mqtt5Client(this._clientConfig(crt));
    // Before anything else: aws-crt emits 'error' for a serious failure of the client (invalid
    // input, a failure of its native part), which would end the process without a listener.
    client.on('error', (e) => {
      log.error('an AWS IoT client failed', e, { mqtt: this.name });
    });
    let hasConnected = false;
    let abandoned = false;
    client.on('messageReceived', (event) => {
      if (abandoned) {
        return;
      }
      // Taken while the event is emitted, or aws-crt acknowledges the message itself.
      const handle = event.acknowledgementControl?.acquireHandle() ?? null;
      const { message } = event;
      void this.receive({
        topic: message.topicName,
        payload: bufferOf(message.payload),
        qos: qosOf(message.qos),
        isRetained: message.retain ?? false,
        // aws-crt does not tell a message sent again.
        isDuplicate: false,
        headers: Object.fromEntries(
          (message.userProperties ?? []).map((p) => [p.name.toLowerCase(), p.value]),
        ),
        ...(message.contentType === undefined ? {} : { contentType: message.contentType }),
        ...(message.subscriptionIdentifiers === undefined
          ? {}
          : { subscriptionIds: message.subscriptionIdentifiers }),
      })
        .then(() => {
          handle?.invokeAcknowledgement();
        })
        // Observed: an acknowledgement on a client that went away is logged, never unhandled.
        .catch((e: unknown) => {
          log.warn('a message could not be acknowledged', e, { mqtt: this.name });
        });
    });
    client.on('connectionSuccess', (event) => {
      if (abandoned || (hasConnected && this._client !== client)) {
        return;
      }
      this._isConnected = true;
      this._limitBytes = event.settings.maximumPacketSizeToServer;
      // A reconnect into a new session (clean by default): the server knows no subscription.
      if (hasConnected && !event.connack.sessionPresent) {
        void this.resubscribe();
      }
      hasConnected = true;
    });
    client.on('disconnection', (event) => {
      if (this._client !== client) {
        return;
      }
      this._isConnected = false;
      log.warn('an AWS IoT connection was lost', event.error, { mqtt: this.name });
    });
    const { promise, resolve, reject } = Promise.withResolvers<undefined>();
    const params = { connection: this.name, driver: this.tech, op: 'connect' };
    const onConnect = (): void => {
      resolve(undefined);
    };
    const onFailure = (event: mqtt5.ConnectionFailureEvent): void => {
      const reasonCode = event.connack?.reasonCode;
      reject(
        reasonCode !== undefined && authCodes.has(reasonCode)
          ? MqttAuthenticationError.from(event.error, { ...params, reasonCode })
          : MqttUnavailableError.from(event.error, params),
      );
    };
    const onAbort = (): void => {
      reject(new MqttUnavailableError(params));
    };
    client.once('connectionSuccess', onConnect);
    client.once('connectionFailure', onFailure);
    signal?.addEventListener('abort', onAbort, { once: true });
    try {
      signal?.throwIfAborted();
      client.start();
      await promise;
      signal?.throwIfAborted();
    } catch (e) {
      abandoned = true;
      this._isConnected = false;
      try {
        client.stop();
      } finally {
        client.close();
      }
      throw e;
    } finally {
      client.removeListener('connectionSuccess', onConnect);
      client.removeListener('connectionFailure', onFailure);
      signal?.removeEventListener('abort', onAbort);
    }
    this._client = client;
    if (this.isReopening) {
      await this.resubscribe();
    }
  }

  protected async disconnect(signal?: AbortSignal): Promise<void> {
    const client = this._client;
    this._client = undefined;
    this._isConnected = false;
    if (client === undefined) {
      return;
    }
    // The caller bounds the close (`callTimeoutMs`, a shutdown budget); without a signal it waits.
    const { promise, resolve } = Promise.withResolvers<undefined>();
    const finish = (): void => {
      resolve(undefined);
    };
    client.once('stopped', finish);
    signal?.addEventListener('abort', finish, { once: true });
    try {
      client.stop();
      if (signal?.aborted !== true) {
        await promise;
      }
    } finally {
      signal?.removeEventListener('abort', finish);
      client.removeListener('stopped', finish);
      client.close();
    }
  }

  /**
   * The health check's question: an UNSUBSCRIBE of a filter no subscriber has, answered with an
   * UNSUBACK ("no subscription existed"); it changes nothing on the server, and AWS IoT policies
   * have no action for it.
   */
  protected async sendPing(): Promise<void> {
    await this.native.unsubscribe({ topicFilters: [this._pingFilter] });
  }

  /**
   * An operation of aws-crt whose acknowledgement did not come in time (`AWS_ERROR_MQTT…TIMEOUT`)
   * is `MqttTimeoutError`; the rest is `MqttUnavailableError`.
   */
  protected override errorClassOf(e: unknown): MqttErrorClass | undefined {
    const name =
      typeof e === 'object' && e !== null ? (e as { error_name?: unknown }).error_name : undefined;
    return typeof name === 'string' && TIMEOUT_NAME.test(name) ? MqttTimeoutError : undefined;
  }

  protected async send(topic: string, message: MqttWireOutgoing): Promise<void> {
    const limitBytes = this._limitBytes;
    // As the server counts: the whole packet, not the payload.
    const bytes = publishBytesOf(topic, message, true);
    if (limitBytes !== undefined && bytes > limitBytes) {
      throw new MqttMessageTooLargeError({
        connection: this.name,
        driver: this.tech,
        bytes,
        limitBytes,
      });
    }
    const headers = Object.entries(message.headers);
    const client = this.native;
    const crt = this._loaded();
    const result = await client.publish({
      topicName: topic,
      payload: message.payload,
      qos: crtQosOf(crt, message.qos),
      retain: message.retain,
      contentType: message.contentType,
      // From the deadline of the message: AWS IoT Core drops it past that.
      ...(message.expirySeconds === undefined
        ? {}
        : { messageExpiryIntervalSeconds: message.expirySeconds }),
      // An empty list of user properties is a malformed packet for some servers.
      ...(headers.length === 0
        ? {}
        : { userProperties: headers.map(([name, value]) => ({ name, value })) }),
    });
    if (result?.reasonCode === crt.mqtt5.PubackReasonCode.QuotaExceeded) {
      throw new MqttQuotaError({
        connection: this.name,
        driver: this.tech,
        op: 'publish',
        reasonCode: result.reasonCode,
      });
    }
    if (result !== undefined && isRefused(result.reasonCode)) {
      throw new MqttPublishRefusedError({
        connection: this.name,
        driver: this.tech,
        reasonCode: result.reasonCode,
        $sensitive: { topic },
      });
    }
  }

  protected async subscribeWire(filters: readonly MqttWireFilter[], id: number): Promise<void> {
    const client = this.native;
    const crt = this._loaded();
    const quotaExceeded = crt.mqtt5.SubackReasonCode.QuotaExceeded;
    const suback = await client.subscribe({
      subscriptions: filters.map((f) => ({ topicFilter: f.filter, qos: crtQosOf(crt, f.qos) })),
      subscriptionIdentifier: id,
    });
    const index = suback.reasonCodes.findIndex((code) => isRefused(code));
    if (index >= 0 && suback.reasonCodes[index] === quotaExceeded) {
      throw new MqttQuotaError({
        connection: this.name,
        driver: this.tech,
        op: 'subscribe',
        filter: filters[index]?.filter ?? '',
        reasonCode: quotaExceeded,
      });
    }
    if (index >= 0) {
      throw new MqttSubscriptionRefusedError({
        connection: this.name,
        driver: this.tech,
        filter: filters[index]?.filter ?? '',
        reasonCode: suback.reasonCodes[index],
      });
    }
  }

  protected async unsubscribeWire(filters: readonly MqttWireFilter[]): Promise<void> {
    await this.native.unsubscribe({ topicFilters: filters.map((f) => f.filter) });
  }

  /**
   * The client config: the transport of the auth (X.509 from the files, SigV4, or the one of
   * `.native(...)`), the endpoint, the port and the connect properties of the options, over
   * `.native(...)`.
   */
  private _clientConfig(crt: typeof AwsCrtModule): mqtt5.Mqtt5ClientConfig {
    const { iot: crtIot } = crt;
    const options = this.resolved();
    const { endpoint, certPath, keyPath } = options;
    const auth = options.auth ?? (certPath === undefined ? 'sigv4' : 'x509');
    if (
      (certPath === undefined) !== (keyPath === undefined) ||
      (auth === 'x509' && certPath === undefined)
    ) {
      throw new DeveloperError(
        'leyyo.mqtt.aws.missing-key',
        `X.509 of MQTT ${this.name} needs both the certificate and the key (MQTT_AWS_CERT_PATH, MQTT_AWS_KEY_PATH)`,
        {
          connection: this.name,
          driver: this.tech,
          hint: 'Mutual TLS signs in with a certificate and its private key together; one without the other cannot connect.',
          fix: "Set both certPath and keyPath (MQTT_AWS_CERT_PATH, MQTT_AWS_KEY_PATH), or neither for auth: 'sigv4';\nfor a certificate from memory use auth: 'none' with the transport in .native(...).",
        },
      );
    }
    let builder: iot.AwsIotMqtt5ClientConfigBuilder | undefined;
    if (auth === 'x509' && certPath !== undefined && keyPath !== undefined) {
      builder = crtIot.AwsIotMqtt5ClientConfigBuilder.newDirectMqttBuilderWithMtlsFromPath(
        endpoint,
        certPath,
        keyPath,
      );
    } else if (auth === 'sigv4') {
      const { region, credentialsProvider } = options;
      builder = crtIot.AwsIotMqtt5ClientConfigBuilder.newWebsocketMqttBuilderWithSigv4Auth(
        endpoint,
        {
          ...(region === undefined ? {} : { region }),
          ...(credentialsProvider === undefined ? {} : { credentialsProvider }),
        },
      );
    }
    if (builder !== undefined && options.caPath !== undefined) {
      builder.withCertificateAuthorityFromPath(undefined, options.caPath);
    }
    const transport: Partial<mqtt5.Mqtt5ClientConfig> = builder?.build() ?? { port: PLAIN_PORT };
    const ownConnect = this.definedOf({
      keepAliveIntervalSeconds: options.keepAliveSeconds,
      clientId: options.clientId,
      username: options.username,
      password: options.password,
    });
    const own = this.definedOf({ hostName: endpoint, port: options.port });
    // The connect properties are merged field by field below.
    const fields = this.definedOf({ ...transport, ...own, connectProperties: undefined });
    const library = this.nativeWithout(this._library, Object.keys(fields));
    const libraryConnect = this.nativeWithout(
      this._library.connectProperties ?? {},
      Object.keys(ownConnect),
      'connectProperties.',
    );
    return {
      ...library,
      ...transport,
      ...own,
      connectProperties: {
        ...transport.connectProperties,
        keepAliveIntervalSeconds: KEEP_ALIVE_SECONDS,
        ...libraryConnect,
        ...ownConnect,
      },
    } as mqtt5.Mqtt5ClientConfig;
  }

  /**
   * Reports the connection to the transport policy of `@leyyo/core` (common-1660): off loopback it
   * goes with TLS and the certificate verified, unless it has an exception (`insecure`). `x509`
   * (port 8883) and `sigv4` (WebSocket on 443) always run over verified TLS; `none` is plain MQTT
   * (port 1883, the CONNECT sends the user and the password as they are) unless `.native(...)`
   * gives a `tlsCtx`. aws-crt's TLS context is opaque, so one given there is reported as
   * verified: whether it checks the peer (`verify_peer`) cannot be read back.
   * @throws {DeveloperError} `leyyo.core.transport.refused`, `leyyo.core.transport.no-reason`.
   */
  private _checkTransport(options: MqttAwsOptions): void {
    const auth = options.auth ?? (options.certPath === undefined ? 'sigv4' : 'x509');
    const port = options.port ?? (auth === 'x509' ? 8883 : auth === 'sigv4' ? 443 : PLAIN_PORT);
    const tls: TransportTls =
      auth !== 'none' || this._library.tlsCtx !== undefined ? 'verified' : 'none';
    const host = options.endpoint.trim();
    transportPolicy.check({
      kind: 'mqtt-aws',
      name: this.name,
      address: `${host.includes(':') ? `[${host}]` : host}:${String(port)}`,
      tls,
      hasCredentials:
        auth !== 'none' ||
        options.username !== undefined ||
        options.password !== undefined ||
        this._library.connectProperties?.username !== undefined ||
        this._library.connectProperties?.password !== undefined,
      insecure: options.insecure,
      setting:
        "MQTT_AWS_AUTH (x509 or sigv4), the tlsCtx of .native(...) for auth: 'none', or MQTT_AWS_INSECURE_REASON",
    });
  }

  /** aws-crt, loaded by the first open. */
  private _loaded(): typeof AwsCrtModule {
    if (this._crt === undefined) {
      throw this._notOpen();
    }
    return this._crt;
  }

  /** `leyyo.mqtt.not-open`: the client exists once the connection is open. */
  private _notOpen(): DeveloperError {
    return new DeveloperError(
      'leyyo.mqtt.not-open',
      `The aws-crt client of MQTT ${this.name} exists once it is connected`,
      {
        connection: this.name,
        driver: this.tech,
        hint: 'The client is created when the connection opens: at bootstrap for a connection with subscribers or an eager one, else on its first publish.',
        fix: `Await mqtts.get('${this.name}').connect() before reading .native, read it after a publish, or open the connection at start with .configure({ eager: true }) (MQTT_EAGER=true).`,
      },
    );
  }
}
