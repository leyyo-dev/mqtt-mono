import { DeveloperError, stereotypes } from '@leyyo/core';
import type { Mqtt } from './mqtt.ts';

declare module '@leyyo/core' {
  interface StereotypeMap {
    mqtt: true;
  }
}

// The registry is global and tests load the package again, so it is defined once.
if (!stereotypes.has('mqtt')) {
  stereotypes.define('mqtt', {
    description: 'A connection to an MQTT server; the driver is its sub-kind',
  });
}

/** The MQTT connections of the process, by name. */
export interface MqttPool {
  /**
   * The connection of the name (`default` when none is given).
   * @throws {DeveloperError} `leyyo.mqtt.not-found` when there is none.
   */
  get(name?: string): Mqtt;
  /** The connection of the name, or `undefined`. */
  find(name?: string): Mqtt | undefined;
  /** Every connection, in the order they were attached. */
  list(): Mqtt[];
  /** Only for tests: forgets every connection and setup without closing them. */
  $testReset(): void;
}

/** The pool with the methods the package uses itself; not exported from the package. */
export class MqttPoolImpl implements MqttPool {
  private readonly _connections = new Map<string, Mqtt>();
  private readonly _pending = new Set<object>();

  get(name = 'default'): Mqtt {
    const found = this._connections.get(name);
    if (found === undefined) {
      throw new DeveloperError('leyyo.mqtt.not-found', 'No MQTT connection of this name', {
        name,
      });
    }
    return found;
  }

  find(name = 'default'): Mqtt | undefined {
    return this._connections.get(name);
  }

  list(): Mqtt[] {
    return [...this._connections.values()];
  }

  $testReset(): void {
    this._connections.clear();
    this._pending.clear();
  }

  /** Remembers a setup until it is attached. */
  track(setup: object): void {
    this._pending.add(setup);
  }

  /**
   * Adds an attached connection.
   * @throws {DeveloperError} `leyyo.mqtt.duplicate-name`.
   */
  add(setup: object, connection: Mqtt): void {
    this._pending.delete(setup);
    if (this._connections.has(connection.name)) {
      throw new DeveloperError(
        'leyyo.mqtt.duplicate-name',
        'An MQTT connection of this name is already attached',
        { name: connection.name },
      );
    }
    this._connections.set(connection.name, connection);
    stereotypes.$leyyo.mark(connection, 'mqtt', { sub: connection.tech });
  }

  /**
   * Stops the start when a setup was created and never attached.
   * @throws {DeveloperError} `leyyo.mqtt.not-attached`.
   */
  verify(): void {
    if (this._pending.size > 0) {
      throw new DeveloperError(
        'leyyo.mqtt.not-attached',
        'An MQTT setup was created but never attached',
        { count: this._pending.size },
      );
    }
  }
}

/** The MQTT connections of the process: `mqtts.get('main')`. */
export const mqtts: MqttPool = new MqttPoolImpl();
