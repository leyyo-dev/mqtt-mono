import { afterEach, describe, test, vi } from 'vitest';
import { strict as assert } from 'node:assert';
import { config, connections, testResets } from '@leyyo/core';
import { testTool } from '@leyyo/core/testing';
import { MqttHost, mqtts, mqttSubscribers } from '@leyyo/mqtt';
import { MQTT_JS_CONFIG, MqttJs } from '@leyyo/mqtt-js';

/** Whether MQTT.js was loaded, and how many clients it made. */
const library = vi.hoisted(() => ({ isLoaded: false, clients: 0 }));

// A stand-in of MQTT.js that tells when it is loaded; no server is needed.
vi.mock('mqtt', async () => {
  library.isLoaded = true;
  const { EventEmitter: Emitter } = await import('node:events');
  class FakeClient extends Emitter {
    connected = false;
    handleMessage: unknown;
    end(): void {
      this.connected = false;
    }
    endAsync(): Promise<void> {
      this.connected = false;
      return Promise.resolve();
    }
  }
  return {
    connect: () => {
      library.clients += 1;
      const client = new FakeClient();
      setImmediate(() => {
        client.connected = true;
        client.emit('connect', {});
      });
      return client;
    },
    // Only `instanceof` reads them; no error of the stand-in is ever made.
    ErrorWithReasonCode: class ErrorWithReasonCode {
      readonly code = 0;
    },
    ErrorWithSubackPacket: class ErrorWithSubackPacket {
      readonly packet = { granted: [] };
    },
  };
});

afterEach(async () => {
  await mqttSubscribers.stop();
  connections.$testReset();
  mqttSubscribers.$testReset();
  mqtts.$testReset();
  config.$testReset();
  await testResets.$testRun();
});

describe('an MQTT.js connection opened on its first use', () => {
  test('[mqtt-t202] MQTT.js loads only when the connection opens, it comes from /sdk only; MQTT_JS_EAGER and _LISTENERS are read from its config', async () => {
    const driver = await import('@leyyo/mqtt-js');
    assert.equal('mqttjs' in driver, false);
    config.load({ sources: [testTool.source({ MQTT_JS_URL: 'mqtt://localhost:1883' })] });
    const lazy = MqttJs.create().configure(MQTT_JS_CONFIG).attach();
    const host = new MqttHost();
    await host.connect();
    await host.serve();
    assert.equal(library.isLoaded, false);
    assert.equal(lazy.isConnected, false);
    await lazy.connect();
    assert.equal(library.isLoaded, true);
    assert.equal(library.clients, 1);
    await host.close();
    mqtts.$testReset();
    connections.$testReset();
    config.$testReset();
    config.load({
      sources: [
        testTool.source({
          MQTT_JS_URL: 'mqtt://localhost:1883',
          MQTT_JS_EAGER: 'true',
          MQTT_JS_LISTENERS: 'off',
        }),
      ],
    });
    const eager = MqttJs.create().configure(MQTT_JS_CONFIG).attach();
    assert.equal(eager.$leyyo.isEager(), true);
    assert.equal(eager.$leyyo.isListening(), false);
    const again = new MqttHost();
    await again.connect();
    assert.equal(eager.isConnected, true);
    assert.equal(library.clients, 2);
    await again.close();
    const sdk = await import('@leyyo/mqtt-js/sdk');
    assert.equal(typeof sdk.mqttjs.connect, 'function');
  });
});
