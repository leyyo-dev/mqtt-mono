import { isIP } from 'node:net';
import {
  type AttachWatch,
  type ConnectionDirection,
  createAttachWatch,
  DeveloperError,
  provider,
  Provider,
  ProviderSetup,
} from '@leyyo/core';
import { MqttUnavailableError } from './errors/mqtt-unavailable.error.ts';

/** The largest remaining length MQTT can encode (four bytes of 7 bits). */
const MQTT_MAX_REMAINING_LENGTH = 268_435_455;

/** The largest packet a broker takes when the options give none: 1 MiB. */
const DEFAULT_MAX_PACKET_BYTES = 1_048_576;

/** Where the broker listens once it started. */
export interface MqttBrokerAddress {
  readonly host: string;
  readonly port: number;
  /** The port of MQTT over WebSocket, when the broker has one (`wsPort`). */
  readonly wsPort?: number;
}

/**
 * What a broker answers its health check with (`checkHealth`) once it listens: `DOWN` when what it
 * depends on (the store its pods share) does not answer, with the state of it in the details.
 */
export interface MqttBrokerHealth {
  readonly status: 'UP' | 'DOWN';
  readonly details: Readonly<Record<string, unknown>>;
}

/** Leyyo options of every MQTT broker (`.broker(...)`). */
export interface MqttBrokerOptions {
  /** 1883 by default; 0 picks a free port. */
  readonly port?: number;
  /**
   * `127.0.0.1` by default: only clients of the same machine reach it. Another host (`0.0.0.0`)
   * needs a broker that authenticates its clients, or `isAnonymousAllowed`.
   */
  readonly host?: string;
  /**
   * Lets the broker listen on a host other than loopback without authenticating its clients; false
   * by default. Only for local development: anyone who reaches the port can publish and subscribe.
   */
  readonly isAnonymousAllowed?: boolean;
  /**
   * The largest MQTT packet a client may send, in bytes of its remaining length; 1 MiB (1048576)
   * by default, a whole number from 1 to 268435455 (the most MQTT can say). A larger packet closes
   * the connection before it is buffered, also before the client is authenticated.
   */
  readonly maxPacketBytes?: number;
  /**
   * A second port for MQTT over WebSocket (`ws://host:wsPort`, the subprotocol `mqtt`), for
   * browsers and devices behind proxies that pass only HTTP; no such port when left out, 0 picks a
   * free one. It listens on the same `host`, with the same authentication and packet limit. TLS
   * (`wss`) ends at the ingress in front of it.
   */
  readonly wsPort?: number;
}

/** Options an MQTT broker setup collects, by setup method. */
export interface MqttBrokerSetupOptions {
  readonly broker?: MqttBrokerOptions;
}

/** The setup of an MQTT broker: `.broker(...)`, the library's own method, `.attach()`. */
export class MqttBrokerSetup<
  P extends MqttBrokerProvider,
  O extends MqttBrokerSetupOptions = MqttBrokerSetupOptions,
> extends ProviderSetup<P, O> {
  /** The options every MQTT broker takes. */
  broker(options: MqttBrokerOptions): this {
    return this.set('broker', options);
  }
}

/**
 * An MQTT broker running inside the process (Aedes), one per process: devices and other clients
 * connect to it over TCP. `MqttBrokerHost` starts it at bootstrap, before the MQTT connections
 * open, and closes it at shutdown, after them.
 */
export abstract class MqttBrokerProvider<N = unknown> extends Provider<N> {
  /**
   * What the broker does: `inbound`, it takes the connections and messages of clients, so it
   * always listens at start (`dsr.3.8`), whatever uses it; `eager` and `listeners` do not apply.
   */
  static direction: ConnectionDirection = 'inbound';

  readonly area = 'mqtt-broker';
  readonly port: number;
  /** The port of MQTT over WebSocket; none when the broker has no such listener. */
  readonly wsPort: number | undefined;
  readonly host: string;
  /** Whether it may listen beyond loopback without authenticating its clients. */
  readonly isAnonymousAllowed: boolean;
  /** The largest MQTT packet a client may send, in bytes of its remaining length. */
  readonly maxPacketBytes: number;

  /**
   * Takes the technology, the name and the options every broker shares; `127.0.0.1` by default.
   * @throws {DeveloperError} `leyyo.mqtt.invalid-options` for a wrong port or maxPacketBytes.
   */
  protected constructor(tech: string, name: string | undefined, options: MqttBrokerOptions = {}) {
    super(tech, name);
    const port = options.port ?? 1883;
    if (!Number.isInteger(port) || port < 0 || port > 65535) {
      throw new DeveloperError(
        'leyyo.mqtt.invalid-options',
        `The port ${String(port)} of the MQTT broker must be a whole number from 0 to 65535`,
        {
          option: 'port',
          value: port,
          hint: 'A TCP port is a whole number from 1 to 65535; 0 lets the system pick a free one.',
          fix: 'Pass a valid port: .broker({ port: 1883 }), or { port: 0 } for a free one in tests.',
        },
      );
    }
    this.port = port;
    const wsPort = options.wsPort;
    if (
      wsPort !== undefined &&
      (!Number.isInteger(wsPort) ||
        wsPort < 0 ||
        wsPort > 65535 ||
        (wsPort !== 0 && wsPort === port))
    ) {
      throw new DeveloperError(
        'leyyo.mqtt.invalid-options',
        `The wsPort ${String(wsPort)} of the MQTT broker must be a whole number from 0 to 65535, other than its port`,
        {
          option: 'wsPort',
          value: wsPort,
          hint: 'MQTT over WebSocket listens on a port of its own, next to the TCP port; 0 lets the system pick a free one.',
          fix: 'Pass another port: .broker({ port: 1883, wsPort: 8083 }), or { wsPort: 0 } for a free one in tests.',
        },
      );
    }
    this.wsPort = wsPort;
    this.host = options.host ?? '127.0.0.1';
    this.isAnonymousAllowed = options.isAnonymousAllowed ?? false;
    const maxPacketBytes = options.maxPacketBytes ?? DEFAULT_MAX_PACKET_BYTES;
    if (
      !Number.isInteger(maxPacketBytes) ||
      maxPacketBytes < 1 ||
      maxPacketBytes > MQTT_MAX_REMAINING_LENGTH
    ) {
      throw new DeveloperError(
        'leyyo.mqtt.invalid-options',
        `The maxPacketBytes ${String(maxPacketBytes)} of the MQTT broker must be a whole number from 1 to ${String(MQTT_MAX_REMAINING_LENGTH)}`,
        {
          option: 'maxPacketBytes',
          value: maxPacketBytes,
          hint: 'It bounds the memory one client can make the broker hold for a packet; MQTT says at most 268435455 bytes.',
          fix: 'Pass a whole number of bytes: .broker({ maxPacketBytes: 1048576 }).',
        },
      );
    }
    this.maxPacketBytes = maxPacketBytes;
  }

  /** What the broker does with its clients: the `static direction` of its class. */
  get direction(): ConnectionDirection {
    return (this.constructor as { direction?: ConnectionDirection }).direction ?? 'inbound';
  }

  /** Whether the host reaches only the same machine (`localhost`, `127.x.x.x`, `::1`). */
  get isLoopback(): boolean {
    const host = this.host.toLowerCase();
    if (host === 'localhost' || host === '::1' || host === '[::1]') {
      return true;
    }
    return isIP(host) === 4 && host.startsWith('127.');
  }

  /**
   * Refuses a broker that would let anyone on the network in: a host other than loopback, without
   * authentication and without `isAnonymousAllowed`. A broker calls it in its constructor.
   * @throws {DeveloperError} `leyyo.mqtt.unauthenticated-broker`.
   */
  protected assertAuthenticated(isAuthenticated: boolean): void {
    if (isAuthenticated || this.isAnonymousAllowed || this.isLoopback) {
      return;
    }
    throw new DeveloperError(
      'leyyo.mqtt.unauthenticated-broker',
      `The MQTT broker would listen on ${this.host} without authenticating its clients`,
      {
        host: this.host,
        hint: 'On a host other than loopback every client that reaches the port could publish and subscribe to any topic.',
        fix: "Authenticate the clients (.aedes({ authenticate, authorizePublish, authorizeSubscribe })), listen on loopback (.broker({ host: '127.0.0.1' })), or, only for local development, .broker({ isAnonymousAllowed: true }).",
      },
    );
  }

  /**
   * Whether the health check of the broker is critical: a failing critical check makes the pod
   * not ready (`DOWN`), so it takes no traffic; a non-critical one makes it `DEGRADED` and it
   * stays ready. False by default; a broker that cannot serve its clients without what it depends
   * on (the store of a clustered one) answers true. Readiness only: the liveness probe asks no
   * check, so a critical one never restarts the pod. Read once, when the check is registered.
   */
  readonly isHealthCritical: boolean = false;

  /**
   * The check of the broker (`mqtt-broker-<name>` of `MqttBrokerHost`): it listens. A broker that
   * depends on more (the store of a clustered one) checks that too and answers its state.
   * @throws {MqttUnavailableError} When the broker does not listen.
   */
  checkHealth(): Promise<MqttBrokerHealth | undefined> {
    if (this.address === undefined) {
      return Promise.reject(
        new MqttUnavailableError({ connection: this.name, driver: this.tech, op: 'listen' }),
      );
    }
    return Promise.resolve(undefined);
  }

  /** The address once it listens, else `undefined`. */
  abstract get address(): MqttBrokerAddress | undefined;

  /** Starts listening. */
  abstract listen(): Promise<MqttBrokerAddress>;

  /** Disconnects the clients and stops listening. */
  abstract close(): Promise<void>;
}

/**
 * The watch of a broker attached after `MqttBrokerHost` started (`createAttachWatch` of
 * `@leyyo/core`, record-39): the host is told of it, and the listen it begins is kept as late
 * work, which the connections wait for before they open and the shutdown before it closes the
 * broker (`pending()`). A test reset ends it: a host of an earlier test never starts what a later
 * one attaches.
 * @internal
 */
export const mqttBrokerAttachWatch: AttachWatch<MqttBrokerProvider> =
  createAttachWatch<MqttBrokerProvider>('leyyo.mqtt.broker-attach-watch');

provider.defineArea<MqttBrokerProvider>({
  area: 'mqtt-broker',
  base: MqttBrokerProvider,
  // The host starts a broker attached after its bootstrap hook (record-39).
  onAttach: (broker) => {
    mqttBrokerAttachWatch.added(broker);
  },
});
