import { config, DeveloperError, logger } from '@leyyo/core';
import {
  Mqtt,
  MqttMessageTooLargeError,
  MqttPublishRefusedError,
  MqttSetup,
  MqttSubscriptionRefusedError,
  MqttUnavailableError,
  type MqttQos,
  type MqttSetupOptions,
  type MqttWireFilter,
  type MqttWireOutgoing,
} from '@leyyo/mqtt';
import { iot, mqtt5 } from 'aws-crt';
import { AwsIotMqttConfig } from './config/aws-iot-mqtt.config.ts';

/** Options an AWS IoT setup collects, by setup method. */
export interface AwsIotMqttSetupOptions extends MqttSetupOptions {
  readonly aws?: mqtt5.Mqtt5ClientConfig;
}

/** The setup of `AwsIotMqtt`: `.aws(...)`, `.mqtt(...)`, `.attach()`. */
export class AwsIotMqttSetup extends MqttSetup<AwsIotMqtt, AwsIotMqttSetupOptions> {
  /**
   * The client config of aws-crt, passed through; usually built with
   * `awsCrt.iot.AwsIotMqtt5ClientConfigBuilder` (X.509 from memory or PKCS#11, a custom authorizer,
   * own credentials). Without it the config is built from `MQTT_AWS_*`.
   */
  aws(options: mqtt5.Mqtt5ClientConfig): this {
    return this.set('aws', options);
  }
}

const log = logger.named('leyyo.mqtt.aws');

/** The first reason code of a refusal in a PUBACK or SUBACK. */
const REFUSED = 0x80;

/** The QoS of aws-crt for each QoS of Leyyo. */
const QOS: Readonly<Record<MqttQos, mqtt5.QoS>> = {
  0: mqtt5.QoS.AtMostOnce,
  1: mqtt5.QoS.AtLeastOnce,
  2: mqtt5.QoS.ExactlyOnce,
};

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
 * `AwsIotMqtt.create('things').attach()` with `MQTT_AWS_ENDPOINT` and a certificate
 * (`MQTT_AWS_CERT_PATH`, `MQTT_AWS_KEY_PATH`), or SigV4 over WebSocket without one. It works with
 * any MQTT 5 server, too (`.aws({ hostName, port })`). The client reconnects and subscribes again
 * on its own; a QoS 1 message is acknowledged once its handlers ran. AWS IoT has no QoS 2.
 */
export class AwsIotMqtt extends Mqtt<mqtt5.Mqtt5Client> {
  private readonly _config: mqtt5.Mqtt5ClientConfig | undefined;
  private _client: mqtt5.Mqtt5Client | undefined;
  private _isConnected = false;
  private _limitBytes: number | undefined;

  /** The setup of an AWS IoT connection. */
  static create(name?: string): AwsIotMqttSetup {
    return new AwsIotMqttSetup(name, (o, n) => new AwsIotMqtt(n, o));
  }

  protected constructor(name: string | undefined, options: Readonly<AwsIotMqttSetupOptions>) {
    super('aws-iot', name, options.mqtt);
    this._config = options.aws;
  }

  /**
   * The client of aws-crt.
   * @throws {DeveloperError} `leyyo.mqtt.aws.not-connected` before `connect`.
   */
  get native(): mqtt5.Mqtt5Client {
    if (this._client === undefined) {
      throw new DeveloperError(
        'leyyo.mqtt.aws.not-connected',
        'The aws-crt client exists once it is connected',
        { mqtt: this.name },
      );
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
   * Connects; fails when the first attempt fails, and reconnects on its own afterwards. Without a
   * config in code it builds one from `MQTT_AWS_*`.
   * @throws {DeveloperError} `leyyo.mqtt.aws.missing-endpoint`, `leyyo.mqtt.aws.missing-key` for a
   * certificate without its key or the other way round.
   * @throws {MqttUnavailableError} When the first attempt fails.
   */
  async connect(): Promise<void> {
    if (this._isConnected) {
      return;
    }
    const client = new mqtt5.Mqtt5Client(this._config ?? this._fromSection());
    client.on('messageReceived', (event) => {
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
        ...(message.subscriptionIdentifiers === undefined
          ? {}
          : { subscriptionIds: message.subscriptionIdentifiers }),
      }).then(() => {
        handle?.invokeAcknowledgement();
      });
    });
    client.on('connectionSuccess', (event) => {
      this._isConnected = true;
      this._limitBytes = event.settings.maximumPacketSizeToServer;
    });
    client.on('disconnection', (event) => {
      this._isConnected = false;
      log.warn('an AWS IoT connection was lost', event.error, { mqtt: this.name });
    });
    await new Promise<void>((resolve, reject) => {
      let isSettled = false;
      client.on('connectionSuccess', () => {
        if (!isSettled) {
          isSettled = true;
          resolve();
        }
      });
      client.on('connectionFailure', (event) => {
        if (!isSettled) {
          isSettled = true;
          client.stop();
          client.close();
          reject(MqttUnavailableError.from(event.error, { mqtt: this.name, op: 'connect' }));
        }
      });
      client.start();
    });
    this._client = client;
  }

  protected async disconnect(): Promise<void> {
    const client = this._client;
    this._client = undefined;
    this._isConnected = false;
    if (client === undefined) {
      return;
    }
    await new Promise<void>((resolve) => {
      client.on('stopped', () => {
        resolve();
      });
      client.stop();
    });
    client.close();
  }

  protected sendPing(): Promise<void> {
    return Promise.resolve();
  }

  protected async send(topic: string, message: MqttWireOutgoing): Promise<void> {
    const limitBytes = this._limitBytes;
    const bytes = message.payload.byteLength;
    if (limitBytes !== undefined && bytes > limitBytes) {
      throw new MqttMessageTooLargeError({ mqtt: this.name, bytes, limitBytes });
    }
    const headers = Object.entries(message.headers);
    const result = await this.native.publish({
      topicName: topic,
      payload: message.payload,
      qos: QOS[message.qos],
      retain: message.retain,
      contentType: message.contentType,
      // An empty list of user properties is a malformed packet for some servers.
      ...(headers.length === 0
        ? {}
        : { userProperties: headers.map(([name, value]) => ({ name, value })) }),
    });
    if (result !== undefined && isRefused(result.reasonCode)) {
      throw new MqttPublishRefusedError({
        mqtt: this.name,
        reasonCode: result.reasonCode,
        $sensitive: { topic },
      });
    }
  }

  protected async subscribeWire(filters: readonly MqttWireFilter[], id: number): Promise<void> {
    const suback = await this.native.subscribe({
      subscriptions: filters.map((f) => ({ topicFilter: f.filter, qos: QOS[f.qos] })),
      subscriptionIdentifier: id,
    });
    const index = suback.reasonCodes.findIndex((code) => isRefused(code));
    if (index >= 0) {
      throw new MqttSubscriptionRefusedError({
        mqtt: this.name,
        filter: filters[index]?.filter ?? '',
        reasonCode: suback.reasonCodes[index],
      });
    }
  }

  protected async unsubscribeWire(filters: readonly MqttWireFilter[]): Promise<void> {
    await this.native.unsubscribe({ topicFilters: filters.map((f) => f.filter) });
  }

  /** The client config of the `MQTT_AWS_*` section: X.509 with a certificate, SigV4 without. */
  private _fromSection(): mqtt5.Mqtt5ClientConfig {
    const section = config.get(AwsIotMqttConfig);
    const { endpoint, certPath, keyPath } = section;
    if (endpoint === undefined) {
      throw new DeveloperError(
        'leyyo.mqtt.aws.missing-endpoint',
        'Give the AWS IoT endpoint in MQTT_AWS_ENDPOINT or a config in .aws(...)',
        { mqtt: this.name },
      );
    }
    if ((certPath === undefined) !== (keyPath === undefined)) {
      throw new DeveloperError(
        'leyyo.mqtt.aws.missing-key',
        'X.509 needs both MQTT_AWS_CERT_PATH and MQTT_AWS_KEY_PATH',
        { mqtt: this.name },
      );
    }
    const builder =
      certPath !== undefined && keyPath !== undefined
        ? iot.AwsIotMqtt5ClientConfigBuilder.newDirectMqttBuilderWithMtlsFromPath(
            endpoint,
            certPath,
            keyPath,
          )
        : iot.AwsIotMqtt5ClientConfigBuilder.newWebsocketMqttBuilderWithSigv4Auth(
            endpoint,
            section.region === undefined ? {} : { region: section.region },
          );
    if (section.caPath !== undefined) {
      builder.withCertificateAuthorityFromPath(undefined, section.caPath);
    }
    if (section.clientId !== undefined) {
      builder.withConnectProperties({
        clientId: section.clientId,
        keepAliveIntervalSeconds: KEEP_ALIVE_SECONDS,
      });
    }
    return builder.build();
  }
}
