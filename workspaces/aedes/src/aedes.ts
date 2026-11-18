import type { EventEmitter } from 'node:events';
import { createServer, type AddressInfo, type Server } from 'node:net';
import { logger, type ProviderFactory } from '@leyyo/core';
import {
  MqttBrokerProvider,
  MqttBrokerSetup,
  type MqttBrokerAddress,
  type MqttBrokerSetupOptions,
} from '@leyyo/mqtt';
import { Aedes, type AedesOptions } from 'aedes';
import { PacketLimitStream } from './packet-limit.ts';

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
 * 3.1 and 3.1.1; clients on MQTT 5 are refused. `native` is the Aedes instance. It listens on
 * `127.0.0.1` by default; another host needs `authenticate` (or `isAnonymousAllowed`). A packet
 * larger than `maxPacketBytes` (1 MiB by default) closes the client's connection before it is read.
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

  /**
   * Takes the options of the setup.
   * @throws {DeveloperError} `leyyo.mqtt.unauthenticated-broker` on a host other than loopback
   * without `authenticate` and without `isAnonymousAllowed`.
   */
  protected constructor(name: string | undefined, options: Readonly<AedesSetupOptions>) {
    super('aedes', name, options.broker);
    this.assertAuthenticated(options.aedes?.authenticate !== undefined);
    this.native = new Aedes(options.aedes);
    // The client id names a device (personal data), so it is not logged.
    this.native.on('clientError', (_client, e) => {
      log.warn('an MQTT client failed', e);
    });
    // Aedes emits `error` when its persistence or its message queue fails; without a listener the
    // process would end. Its types leave the event out, so it is added on the emitter it extends.
    const emitter: EventEmitter = this.native;
    emitter.on('error', (e: unknown) => {
      log.error('the MQTT broker failed', e);
    });
    // Aedes and its parser have no packet size limit: a client could make it buffer 256 MB before
    // it is authenticated. The socket is read through a guard that closes it first.
    this._server = createServer((socket) => {
      const guarded = new PacketLimitStream(socket, this.maxPacketBytes, (length) => {
        // The client id and the address name a device (personal data), so they are not logged.
        log.warn('an MQTT client sent a packet over maxPacketBytes; its connection is closed', {
          length,
          maxPacketBytes: this.maxPacketBytes,
        });
      });
      this.native.handle(guarded);
    });
    // Errors after the start (EMFILE, ...) are logged; without a listener they would stop the process.
    this._server.on('error', (e) => {
      if (this._address !== undefined) {
        log.error('the MQTT broker server failed', e, {
          host: this.host,
          port: this._address.port,
          isListening: this._server.listening,
        });
      }
    });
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
