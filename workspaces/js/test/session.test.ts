import { afterEach, describe, test, vi } from 'vitest';
import { strict as assert } from 'node:assert';
import { config, logger } from '@leyyo/core';
import { testMatch } from '@leyyo/core/testing';
import { MqttUnavailableError, mqtts } from '@leyyo/mqtt';
import { MqttJs } from '@leyyo/mqtt-js';
import type * as Mqtt from 'mqtt';
import type { IClientOptions } from 'mqtt';

/** The client options of every `connect` of MQTT.js, in order. */
const { connects } = vi.hoisted(() => ({ connects: [] as IClientOptions[] }));

vi.mock('mqtt', async (importOriginal) => {
  const original = await importOriginal<typeof Mqtt>();
  return {
    ...original,
    // Wrapped in vi.fn: a named function in a hoisted factory would need a helper of the bundler.
    connect: vi.fn((url: string, options: IClientOptions) => {
      connects.push(options);
      return original.connect(url, options);
    }),
  };
});

afterEach(() => {
  connects.length = 0;
  mqtts.$testReset();
  config.$testReset();
  logger.$testReset();
});

/** Connects to a port nobody listens on and gives the CONNECT properties MQTT.js got. */
async function propertiesOf(
  name: string,
  options: Parameters<ReturnType<typeof MqttJs.create>['configure']>[0],
  native?: IClientOptions,
): Promise<IClientOptions['properties']> {
  const setup = MqttJs.create(name).configure(options);
  const mqtt = (native === undefined ? setup : setup.native(native)).attach();
  await assert.rejects(mqtt.connect(), MqttUnavailableError);
  assert.equal(connects.length, 1);
  return connects[0]?.properties;
}

describe('session expiry', () => {
  const url = 'mqtt://127.0.0.1:1';

  test('[mqtt-t195] a persistent session on MQTT 5 sends a session expiry: one day by default, the options and .native(...) set it', async () => {
    testMatch.same(await propertiesOf('default', { url, clean: false, reconnectPeriodMs: 0 }), {
      sessionExpiryInterval: 86_400,
    });
    connects.length = 0;
    testMatch.same(
      await propertiesOf('own', {
        url,
        clean: false,
        reconnectPeriodMs: 0,
        sessionExpirySeconds: 600,
      }),
      { sessionExpiryInterval: 600 },
    );
    connects.length = 0;
    testMatch.same(
      await propertiesOf(
        'native',
        { url, clean: false, reconnectPeriodMs: 0 },
        { properties: { sessionExpiryInterval: 120, receiveMaximum: 10 } },
      ),
      { sessionExpiryInterval: 120, receiveMaximum: 10 },
    );
  });

  test('[mqtt-t196] a clean session and MQTT 3.1.1 send no session expiry', async () => {
    assert.equal(await propertiesOf('clean', { url, reconnectPeriodMs: 0 }), undefined);
    connects.length = 0;
    assert.equal(
      await propertiesOf('v4', { url, clean: false, protocolVersion: 4, reconnectPeriodMs: 0 }),
      undefined,
    );
  });
});
