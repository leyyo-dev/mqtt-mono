import { createServer, type AddressInfo, type Server } from 'node:net';
import { logger, type ProviderFactory } from '@leyyo/core';
import {
  MqttBrokerProvider,
  MqttBrokerSetup,
  type MqttBrokerAddress,
  type MqttBrokerSetupOptions,
} from '@leyyo/mqtt';
import { Aedes, type AedesOptions } from 'aedes';

/** Options an Aedes setup collects, by setup method. */
export interface AedesSetupOptions extends MqttBrokerSetupOptions {
  readonly aedes?: AedesOptions;
}

/** The setup of `AedesProvider`: `.aedes(...)`, `.broker(...)`, `.attach()`. */
export class AedesSetup extends MqttBrokerSetup<AedesProvider, AedesSetupOptions> {
  /**
   * Aedes's own options, passed through: `authenticate`, `authorizePublish`, `authorizeSubscribe`,
   * `persistence`, `mq` (for several pods), limits and timeouts.
   */
  aedes(options: AedesOptions): this {
    return this.set('aedes', options);
  }
}

const log = logger.named('leyyo.mqtt.AedesProvider');

/**
 * An MQTT broker inside the process, on Aedes, over TCP:
 * `AedesProvider.create().aedes({ authenticate }).broker({ port: 1883 }).attach()`. It speaks MQTT
 * 3.1 and 3.1.1; clients on MQTT 5 are refused. `native` is the Aedes instance.
 */
export class AedesProvider extends MqttBrokerProvider<Aedes> {
  readonly native: Aedes;
  private readonly _server: Server;
  private _address: MqttBrokerAddress | undefined;

  /** The setup of an Aedes broker. */
  static create(name?: string): AedesSetup {
    const factory: ProviderFactory<AedesProvider, AedesSetupOptions> = (o, n) =>
      new AedesProvider(n, o);
    return new AedesSetup(name, factory);
  }

  protected constructor(name: string | undefined, options: Readonly<AedesSetupOptions>) {
    super('aedes', name, options.broker);
    this.native = new Aedes(options.aedes);
    this.native.on('clientError', (client, e) => {
      log.warn('an MQTT client failed', e, { clientId: client.id });
    });
    this._server = createServer((socket) => this.native.handle(socket));
  }

  /** The address once it listens. */
  get address(): MqttBrokerAddress | undefined {
    return this._address;
  }

  /** Starts Aedes and listens on the port. */
  async listen(): Promise<MqttBrokerAddress> {
    if (this._address !== undefined) {
      return this._address;
    }
    await this.native.listen();
    await new Promise<void>((resolve, reject) => {
      this._server.once('error', reject);
      this._server.listen(this.port, this.host, () => {
        this._server.off('error', reject);
        resolve();
      });
    });
    const { port } = this._server.address() as AddressInfo;
    this._address = { host: this.host, port };
    log.info('the MQTT broker listens', { host: this.host, port });
    return this._address;
  }

  /** Disconnects the clients, closes Aedes and stops listening. */
  async close(): Promise<void> {
    if (this._address === undefined) {
      return;
    }
    this._address = undefined;
    const closed = new Promise<void>((resolve) => {
      this._server.close(() => {
        resolve();
      });
    });
    await new Promise<void>((resolve) => {
      this.native.close(() => {
        resolve();
      });
    });
    await closed;
  }
}
