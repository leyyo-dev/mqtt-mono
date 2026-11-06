import { attachGuard, DeveloperError } from '@leyyo/core';
import type { Mqtt, MqttOptions } from './mqtt.ts';
import { mqtts, type MqttPoolImpl } from './pool.ts';

// The pool with the methods the package uses itself.
const mqttPool = mqtts as MqttPoolImpl;

/** Options an MQTT setup collects, by setup method. */
export interface MqttSetupOptions {
  readonly mqtt?: MqttOptions;
}

/** Creates the connection from the collected options; a driver passes a closure over its constructor. */
export type MqttFactory<C extends Mqtt, O extends MqttSetupOptions> = (
  options: Readonly<Partial<O>>,
  name: string | undefined,
) => C;

/**
 * The setup of an MQTT connection: `.mqtt(...)`, the driver's own method, `.attach()`. Each
 * method is called at most once; a setup is attached once, and one never attached stops the start.
 */
export class MqttSetup<C extends Mqtt, O extends MqttSetupOptions = MqttSetupOptions> {
  private readonly _name: string | undefined;
  private readonly _create: MqttFactory<C, O>;
  private readonly _options: Partial<O> = {};
  private _isUsed = false;

  /** Takes the name given to `create` and how the connection is made. */
  constructor(name: string | undefined, create: MqttFactory<C, O>) {
    this._name = name;
    this._create = create;
    mqttPool.track(this);
  }

  /** The Leyyo options every MQTT connection takes. */
  mqtt(options: MqttOptions): this {
    return this.set('mqtt', options);
  }

  /**
   * Creates the connection and adds it to the pool; it opens at bootstrap.
   * @throws {DeveloperError} `leyyo.core.pool.attach-in-construction`,
   * `leyyo.core.pool.attach-from-package` (`attachGuard`), `leyyo.mqtt.attached`,
   * `leyyo.mqtt.duplicate-name` and the checks of the connection.
   */
  attach(): C {
    this._assertOpen();
    attachGuard.check({
      kind: 'MQTT connection',
      name: this._name ?? 'default',
      owner: '@leyyo/mqtt',
    });
    this._isUsed = true;
    const connection = this._create(this._options, this._name);
    mqttPool.add(this, connection);
    return connection;
  }

  /**
   * Stores the options of one setup method.
   * @throws {DeveloperError} `leyyo.mqtt.repeated-option`, `leyyo.mqtt.attached`.
   */
  protected set<K extends keyof O>(key: K, value: O[K]): this {
    this._assertOpen();
    if (Object.hasOwn(this._options, key)) {
      throw new DeveloperError(
        'leyyo.mqtt.repeated-option',
        `.${String(key)}() can be called once on an MQTT setup`,
        { method: String(key) },
      );
    }
    this._options[key] = value;
    return this;
  }

  private _assertOpen(): void {
    if (this._isUsed) {
      throw new DeveloperError(
        'leyyo.mqtt.attached',
        'This MQTT setup is already attached; create a new one',
      );
    }
  }
}
