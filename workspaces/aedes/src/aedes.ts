import type { EventEmitter } from 'node:events';
import { createServer as createHttpServer, type Server as HttpServer } from 'node:http';
import { createServer, type AddressInfo, type Server } from 'node:net';
import type { Duplex } from 'node:stream';
import { logger, type ProviderFactory } from '@leyyo/core';
import {
  MqttBrokerProvider,
  MqttBrokerSetup,
  type MqttBrokerAddress,
  type MqttBrokerSetupOptions,
} from '@leyyo/mqtt';
import { Aedes, type AedesOptions } from 'aedes';
import { createWebSocketStream, WebSocketServer } from 'ws';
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

/** The subprotocols of MQTT over WebSocket: 3.1.1 (and 5), then 3.1. */
const WS_PROTOCOLS = ['mqtt', 'mqttv3.1'] as const;

/**
 * An MQTT broker inside the process, on Aedes, over TCP and, with `wsPort`, over WebSocket too:
 * `AedesProvider.create().aedes({ authenticate }).broker({ port: 1883 }).attach()`. It speaks MQTT
 * 3.1 and 3.1.1; clients on MQTT 5 are refused. `native` is the Aedes instance. It listens on
 * `127.0.0.1` by default; another host needs `authenticate` (or `isAnonymousAllowed`). A packet
 * larger than `maxPacketBytes` (1 MiB by default) closes the client's connection before it is read.
 * @see MQTT 3.1.1 / 5.0
 */
export class AedesProvider extends MqttBrokerProvider<Aedes> {
  readonly native: Aedes;
  private readonly _server: Server;
  /** The HTTP server and the WebSocket server of `wsPort`; none without it. */
  private readonly _wsHttp: HttpServer | undefined;
  private readonly _ws: WebSocketServer | undefined;
  private readonly _sockets = new Set<Duplex>();
  private _starting: Promise<MqttBrokerAddress> | undefined;
  private _closing: Promise<void> | undefined;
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
      this._take(socket);
    });
    if (this.wsPort !== undefined) {
      // Anything but a WebSocket upgrade has no business on this port.
      this._wsHttp = createHttpServer((_request, response) => {
        response.writeHead(426, { connection: 'close', upgrade: 'websocket' }).end();
      });
      this._ws = new WebSocketServer({
        server: this._wsHttp,
        // A message carries a packet: one past the packet limit (and its fixed header) is refused
        // by `ws` before it is buffered, as `PacketLimitStream` does for the bytes inside.
        maxPayload: this.maxPacketBytes + 5,
        handleProtocols: (protocols) =>
          WS_PROTOCOLS.find((protocol) => protocols.has(protocol)) ?? false,
      });
      this._ws.on('connection', (socket) => {
        if (socket.protocol === '') {
          // MQTT over WebSocket names its subprotocol; another client is no MQTT client.
          socket.close(1002);
          return;
        }
        this._take(createWebSocketStream(socket));
      });
      this._ws.on('error', (e) => {
        if (this._address !== undefined) {
          log.error('the WebSocket server of the MQTT broker failed', e, { host: this.host });
        }
      });
    }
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

  /**
   * Hands a client's stream (its TCP socket, or the stream of its WebSocket) to Aedes behind the
   * packet limit; a client that comes before the start or during the close is dropped.
   */
  private _take(socket: Duplex): void {
    if (this._address === undefined || this._closing !== undefined) {
      socket.destroy();
      return;
    }
    this._sockets.add(socket);
    socket.once('close', () => {
      this._sockets.delete(socket);
    });
    const guarded = new PacketLimitStream(socket, this.maxPacketBytes, (length) => {
      // The client id and the address name a device (personal data), so they are not logged.
      log.warn('an MQTT client sent a packet over maxPacketBytes; its connection is closed', {
        length,
        maxPacketBytes: this.maxPacketBytes,
      });
    });
    this.native.handle(guarded);
  }

  /** The address once it listens. */
  get address(): MqttBrokerAddress | undefined {
    return this._address;
  }

  /** Starts Aedes and listens on the port. Concurrent calls share the start. */
  async listen(): Promise<MqttBrokerAddress> {
    if (this._closing !== undefined) {
      await this._closing;
    }
    if (this._address !== undefined) {
      return this._address;
    }
    this._starting ??= this._listen().finally(() => {
      this._starting = undefined;
    });
    return this._starting;
  }

  private async _listen(): Promise<MqttBrokerAddress> {
    // Bind first. A failed bind must not start Aedes timers or close a reusable message queue.
    await this._bind(this._server, this.port);
    try {
      if (this._wsHttp !== undefined && this.wsPort !== undefined) {
        await this._bind(this._wsHttp, this.wsPort);
      }
      await this.native.listen();
    } catch (e) {
      await this._stopResources().catch((failure: unknown) => {
        log.warn('the MQTT broker could not release its resources after a failed start', failure);
      });
      throw e;
    }
    const { port } = this._server.address() as AddressInfo;
    const wsPort = (this._wsHttp?.address() as AddressInfo | null | undefined)?.port;
    this._address = { host: this.host, port, ...(wsPort === undefined ? {} : { wsPort }) };
    log.info('the MQTT broker listens', { host: this.host, port, wsPort });
    return this._address;
  }

  private _bind(server: Server, port: number): Promise<void> {
    return new Promise<void>((resolve, reject) => {
      const cleanup = (): void => {
        server.off('error', onError);
        server.off('listening', onListening);
      };
      const onError = (error: Error): void => {
        cleanup();
        reject(error);
      };
      const onListening = (): void => {
        cleanup();
        resolve();
      };
      server.once('error', onError);
      server.once('listening', onListening);
      try {
        server.listen(port, this.host);
      } catch (e) {
        cleanup();
        throw e;
      }
    });
  }

  /** Disconnects the clients, closes Aedes and stops listening. */
  async close(): Promise<void> {
    this._closing ??= this._stop().finally(() => {
      this._closing = undefined;
    });
    await this._closing;
  }

  private async _stop(): Promise<void> {
    await this._starting?.catch(() => undefined);
    if (this._address === undefined) {
      return;
    }
    this._address = undefined;
    await this._stopResources();
  }

  private async _stopResources(): Promise<void> {
    const closed = [this._server, this._wsHttp].map(
      (server) =>
        new Promise<void>((resolve) => {
          if (server === undefined) {
            resolve();
            return;
          }
          server.close(() => {
            resolve();
          });
        }),
    );
    const nativeClosed = this._closeNative();
    // Aedes only closes clients that completed CONNECT. The servers own all sockets.
    this._sockets.forEach((socket) => {
      socket.destroy();
    });
    // A WebSocket still in its handshake has no stream yet.
    this._ws?.clients.forEach((client) => {
      client.terminate();
    });
    await Promise.all([nativeClosed, ...closed]);
  }

  private _closeNative(): Promise<void> {
    return new Promise<void>((resolve) => {
      this.native.close(() => {
        resolve();
      });
    });
  }
}
