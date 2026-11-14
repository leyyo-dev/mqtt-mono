import { config, DeveloperError } from '@leyyo/core';

/** Small helpers of the tests of the MQTT packages. */
export class MqttTesting {
  /** The key of the developer error that `call` throws, or `undefined` for anything else. */
  codeOf(call: () => unknown): string | undefined {
    try {
      call();
    } catch (e) {
      return e instanceof DeveloperError ? e.code : undefined;
    }
    return undefined;
  }

  /** Loads the config from the given keys only; without keys, from none. */
  loadConfig(values: Readonly<Record<string, string>> = {}): void {
    config.load({
      sources: [{ name: 'test', keys: () => Object.keys(values), get: (k) => values[k] }],
    });
  }
}

/** The helpers of the tests of the MQTT packages. */
export const mqttTesting = new MqttTesting();
