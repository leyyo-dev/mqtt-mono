import type * as MqttJsModule from 'mqtt';

/**
 * MQTT.js, loaded on its first use (when a connection opens): an application whose connection
 * never opens never loads it.
 */
interface MqttJsLibrary {
  /** The module, once `load` has resolved; `undefined` before. */
  readonly loaded: typeof MqttJsModule | undefined;
  /** Loads `mqtt` once; later calls share the same load. */
  load(): Promise<typeof MqttJsModule>;
}

class MqttJsLibraryImpl implements MqttJsLibrary {
  private _loading: Promise<typeof MqttJsModule> | undefined;
  private _loaded: typeof MqttJsModule | undefined;

  get loaded(): typeof MqttJsModule | undefined {
    return this._loaded;
  }

  load(): Promise<typeof MqttJsModule> {
    this._loading ??= import('mqtt').then((m) => {
      this._loaded = m;
      return m;
    });
    return this._loading;
  }
}

/** MQTT.js, loaded on its first use. */
export const mqttJsLibrary: MqttJsLibrary = new MqttJsLibraryImpl();
