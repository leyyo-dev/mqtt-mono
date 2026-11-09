import { DeveloperError, provider, Provider, ProviderSetup } from '@leyyo/core';

/** Where the broker listens once it started. */
export interface MqttBrokerAddress {
  readonly host: string;
  readonly port: number;
}

/** Leyyo options of every MQTT broker (`.broker(...)`). */
export interface MqttBrokerOptions {
  /** 1883 by default; 0 picks a free port. */
  readonly port?: number;
  /** `0.0.0.0` by default. */
  readonly host?: string;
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
  readonly area = 'mqtt-broker';
  readonly port: number;
  readonly host: string;

  /**
   * Takes the technology, the name and the options every broker shares.
   * @throws {DeveloperError} `leyyo.mqtt.invalid-options`.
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
    this.host = options.host ?? '0.0.0.0';
  }

  /** The address once it listens, else `undefined`. */
  abstract get address(): MqttBrokerAddress | undefined;

  /** Starts listening. */
  abstract listen(): Promise<MqttBrokerAddress>;

  /** Disconnects the clients and stops listening. */
  abstract close(): Promise<void>;
}

provider.defineArea<MqttBrokerProvider>({ area: 'mqtt-broker', base: MqttBrokerProvider });
