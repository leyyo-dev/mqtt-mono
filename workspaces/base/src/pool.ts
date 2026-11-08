import {
  DeveloperError,
  stereotypes,
  type HookTransport,
  type HookAddOptions,
  testResets,
} from '@leyyo/core';
import { MQTT_DEFAULT_NAME, type MqttBase } from './base.ts';
import { mqttHooks, type MqttHook } from './hooks.ts';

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
   * The connection of the name (`main` when none is given).
   * @throws {DeveloperError} `leyyo.mqtt.not-found` when there is none.
   */
  get(name?: string): MqttBase;
  /** The connection of the name, or `undefined`. */
  find(name?: string): MqttBase | undefined;
  /** Every connection, in the order they were attached. */
  list(): MqttBase[];
  /**
   * Attaches a hook (`docs/hooks.md` of leyyo/common-mono): an `MqttHook`, or a transport whose
   * `send` takes `mqtt.opened` and `mqtt.closed`. Every hook gets every event; secrets of the
   * driver's config go out as digests made with `options.digestKey`, else they are left out.
   * It reaches every connection without hooks of its own (`.hook(...)` of its setup); with
   * `options.override` also those, and their own hooks are skipped then. Only the application
   * attaches.
   * @throws {DeveloperError} `leyyo.core.pool.attach-in-construction`,
   * `leyyo.core.pool.attach-from-package`.
   */
  hook(hook: MqttHook | HookTransport, options?: HookAddOptions): void;
  /** Only for tests: forgets every connection, setup and hook without closing them. */
  $testReset(): void;
}

/** The pool with the methods the package uses itself; not exported from the package. */
export class MqttPoolImpl implements MqttPool {
  private readonly _connections = new Map<string, MqttBase>();
  private readonly _pending = new Set<object>();

  get(name = MQTT_DEFAULT_NAME): MqttBase {
    const found = this._connections.get(name);
    if (found === undefined) {
      throw new DeveloperError('leyyo.mqtt.not-found', 'No MQTT connection of this name', {
        name,
      });
    }
    return found;
  }

  find(name = MQTT_DEFAULT_NAME): MqttBase | undefined {
    return this._connections.get(name);
  }

  list(): MqttBase[] {
    return [...this._connections.values()];
  }

  hook(hook: MqttHook | HookTransport, options?: HookAddOptions): void {
    mqttHooks.add(hook, options);
  }

  $testReset(): void {
    this._connections.clear();
    this._pending.clear();
    mqttHooks.$testReset();
  }

  /** Remembers a setup until it is attached. */
  track(setup: object): void {
    this._pending.add(setup);
  }

  /** Forgets a setup that was built outside the pool (`MqttSetup.$leyyo.build()`). */
  untrack(setup: object): void {
    this._pending.delete(setup);
  }

  /**
   * Adds an attached connection.
   * @throws {DeveloperError} `leyyo.mqtt.duplicate-name`.
   */
  add(setup: object, connection: MqttBase): void {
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

// Back to the start in a test: testResets.$testRun() of @leyyo/core.
testResets.register('leyyo.mqtt.mqtts', () => {
  mqtts.$testReset();
});
