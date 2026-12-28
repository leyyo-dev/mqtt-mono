import type { EventEmitter } from 'node:events';
import { createServer as createHttpServer, type Server as HttpServer } from 'node:http';
import { createServer, type AddressInfo, type Server } from 'node:net';
import { type Duplex, Readable } from 'node:stream';
import { DeveloperError, logger, type ProviderFactory } from '@leyyo/core';
import {
  MqttBrokerProvider,
  MqttBrokerSetup,
  type MqttBrokerAddress,
  type MqttBrokerHealth,
  type MqttBrokerSetupOptions,
} from '@leyyo/mqtt';
import { Aedes, type AedesOptions } from 'aedes';
import { createWebSocketStream, WebSocketServer } from 'ws';
import type { AedesCluster, AedesClusterParts } from './aedes-cluster.ts';
import { ConnackHold } from './connack-hold.ts';
import { DuplicateWindow } from './duplicate-window.ts';
import { PacketLimitStream } from './packet-limit.ts';
import { OwnHold } from './own-hold.ts';
import { Qos1Repair } from './qos1-repair.ts';
import { Qos2Repair } from './qos2-repair.ts';
import { FQN } from './leyyo/namespace.ts';

/** Options an Aedes setup collects, by setup method. */
export interface AedesSetupOptions extends MqttBrokerSetupOptions {
  readonly aedes?: AedesOptions;
  readonly cluster?: AedesCluster;
}

/** The setup of `AedesProvider`: `.aedes(...)`, `.cluster(...)`, `.broker(...)`, `.attach()`. */
export class AedesSetup extends MqttBrokerSetup<AedesProvider, AedesSetupOptions> {
  /**
   * Aedes's own options, passed through: `authenticate`, `authorizePublish`, `authorizeSubscribe`,
   * `persistence`, `mq`, limits and timeouts.
   */
  aedes(options: AedesOptions): this {
    return this.set('aedes', options);
  }

  /**
   * Several pods of the broker behind one address: the store the pods share
   * (`AedesRedis.create(...)` of `@leyyo/mqtt-aedes-redis`). Without it the broker keeps
   * everything in the memory of its process, as one pod does.
   */
  cluster(cluster: AedesCluster): this {
    return this.set('cluster', cluster);
  }
}

/**
 * How long a clustered broker waits for Aedes to close before it releases the shared store anyway,
 * in milliseconds: Aedes ends its message queue with a command, which a lost server never answers.
 */
const CLUSTER_CLOSE_MS = 5000;

const log = logger.named(FQN.of('AedesProvider'));

/** The subprotocols of MQTT over WebSocket: 3.1.1 (and 5), then 3.1. */
const WS_PROTOCOLS = ['mqtt', 'mqttv3.1'] as const;

/**
 * An MQTT broker inside the process, on Aedes, over TCP and, with `wsPort`, over WebSocket too:
 * `AedesProvider.create().aedes({ authenticate }).broker({ port: 1883 }).attach()`. It speaks MQTT
 * 3.1 and 3.1.1; clients on MQTT 5 are refused. `native` is the Aedes instance. It listens on
 * `127.0.0.1` by default; another host needs `authenticate` (or `isAnonymousAllowed`). A packet
 * larger than `maxPacketBytes` (1 MiB by default) closes the client's connection before it is read.
 * Subscriptions, retained messages, sessions and wills live in the memory of the process; with
 * `.cluster(...)` they live in the store the pods share, and Aedes is made when the broker starts.
 * @see MQTT 3.1.1 / 5.0
 */
export class AedesProvider extends MqttBrokerProvider<Aedes> {
  private readonly _options: AedesOptions | undefined;
  /**
   * Critical only with a `.cluster(...)` whose store says so (`isCritical`): the broker of one
   * pod, with its state in memory, depends on nothing and stays non-critical.
   */
  override readonly isHealthCritical: boolean;
  private readonly _cluster: AedesCluster | undefined;
  /** Aedes: made in the constructor, or at each start with `.cluster(...)`. */
  private _native: Aedes | undefined;
  /** What the cluster opened for the running Aedes. */
  private _parts: AedesClusterParts | undefined;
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
    this._options = options.aedes;
    this._cluster = options.cluster;
    this.isHealthCritical = options.cluster?.isCritical === true;
    if (
      this._cluster !== undefined &&
      (options.aedes?.persistence !== undefined || options.aedes?.mq !== undefined)
    ) {
      throw new DeveloperError(
        'leyyo.mqtt.aedes.cluster-conflict',
        'The Aedes broker got a cluster and a persistence or message queue of its own',
        {
          hint: '.cluster(...) gives Aedes its persistence and its message queue; .aedes({ persistence, mq }) gives them too, and only one pair can run.',
          fix: 'Keep one: .cluster(...) for the store of Leyyo, or .aedes({ persistence, mq }) for instances you make and close yourself.',
        },
      );
    }
    if (this._cluster === undefined) {
      this._native = this._create(options.aedes);
    }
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
   * Aedes itself.
   * @throws {DeveloperError} `leyyo.mqtt.aedes.not-started` with `.cluster(...)` before the first
   * start: Aedes is made from the shared store, which opens when the broker starts.
   */
  get native(): Aedes {
    if (this._native === undefined) {
      throw new DeveloperError(
        'leyyo.mqtt.aedes.not-started',
        'The Aedes instance of a clustered broker exists once the broker started',
        {
          hint: 'With .cluster(...) Aedes is made at the start, from the persistence and the message queue the shared store gives; without it Aedes exists from the setup on.',
          fix: 'Read .native after bootstrap (or after await broker.listen()); check broker.address when unsure.',
        },
      );
    }
    return this._native;
  }

  /** Makes Aedes with the listeners that keep its errors from stopping the process. */
  private _create(options: AedesOptions | undefined): Aedes {
    this._guardRetained(options?.persistence);
    const native = new Aedes(options);
    // The client id names a device (personal data), so it is not logged.
    native.on('clientError', (_client, e) => {
      log.warn('an MQTT client failed', e);
    });
    // Aedes emits `error` when its persistence or its message queue fails; without a listener the
    // process would end. Its types leave the event out, so it is added on the emitter it extends.
    const emitter: EventEmitter = native;
    emitter.on('error', (e: unknown) => {
      log.error('the MQTT broker failed', e);
    });
    // Nothing goes to a client before its CONNACK (`_take` holds it until here).
    native.on('connackSent', (_connack, client) => {
      ConnackHold.release(client);
    });
    return native;
  }

  /**
   * Gives the streams of retained messages of a persistence an `error` listener. Aedes pipes such
   * a stream to a new subscriber without one, so a store that fails the read (a Redis that is
   * away) would end the process with an uncaught exception; the failure is logged, and the
   * subscriber, whose SUBACK is sent already, gets no retained message.
   */
  private _guardRetained(persistence: unknown): void {
    if (persistence === null || typeof persistence !== 'object') {
      return;
    }
    const store = persistence as Record<string, unknown>;
    for (const method of ['createRetainedStream', 'createRetainedStreamCombi']) {
      const create = store[method];
      if (typeof create !== 'function') {
        continue;
      }
      store[method] = (...args: unknown[]): unknown => {
        const stream: unknown = Reflect.apply(create, persistence, args);
        if (stream instanceof Readable) {
          stream.on('error', (e: unknown) => {
            log.warn('the MQTT broker could not read the retained messages of a subscription', e);
          });
        }
        return stream;
      };
    }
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
    const client = this.native.handle(guarded);
    DuplicateWindow.watch(client);
    OwnHold.watch(client);
    ConnackHold.watch(client, socket);
  }

  /** The address once it listens. */
  get address(): MqttBrokerAddress | undefined {
    return this._address;
  }

  /**
   * The check of the broker: it listens, and with `.cluster(...)` the store its pods share answers
   * (`DOWN` with the state of the store's connections otherwise).
   * @throws {MqttUnavailableError} When the broker does not listen.
   */
  override async checkHealth(): Promise<MqttBrokerHealth | undefined> {
    await super.checkHealth();
    return this._parts?.check?.();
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
      if (this._cluster !== undefined) {
        // Opened after the bind: a pod that cannot listen opens no connection to the store.
        const parts = await this._cluster.open();
        this._parts = parts;
        this._native = this._create({
          ...this._options,
          persistence: parts.persistence,
          mq: parts.mq,
        });
      }
      await this.native.listen();
      // Aedes has its persistence from its listen on.
      Qos1Repair.attach(this.native);
      Qos2Repair.attach(this.native);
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

  private async _closeNative(): Promise<void> {
    const native = this._native;
    const parts = this._parts;
    this._parts = undefined;
    if (native === undefined) {
      // A cluster whose store did not open: nothing was made.
      await parts?.close();
      return;
    }
    const closed = new Promise<void>((resolve) => {
      native.close(() => {
        resolve();
      });
    });
    if (parts === undefined) {
      await closed;
      return;
    }
    // Aedes closes its message queue with a command; a store that is away never answers it.
    let timer: NodeJS.Timeout | undefined;
    const late = new Promise<'late'>((resolve) => {
      timer = setTimeout(() => {
        resolve('late');
      }, CLUSTER_CLOSE_MS);
    });
    const first = await Promise.race([closed, late]);
    clearTimeout(timer);
    if (first === 'late') {
      log.warn('the MQTT broker released its shared store before Aedes closed', {
        waitedMs: CLUSTER_CLOSE_MS,
      });
    }
    await parts.close();
  }
}
