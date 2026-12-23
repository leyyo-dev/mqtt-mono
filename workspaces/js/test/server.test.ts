import { describe, test, vi } from 'vitest';
import { strict as assert } from 'node:assert';
import { testMatch, testTool } from '@leyyo/core/testing';
import { mqttSuite } from '@leyyo/mqtt-testing';
import { MqttJs } from '@leyyo/mqtt-js';
import { vitestKit } from '@leyyo/test/vitest';

// Runs against a real server on MQTT 5 when MQTT_JS_URL is set (e.g. `mqtt://127.0.0.1:31883` of
// `ly-mosquitto`, with MQTT_JS_USERNAME and MQTT_JS_PASSWORD); skipped otherwise. Topics of a run
// carry a domain of their own.
const env = testTool.envOf('MQTT_JS');
const url = env['url'];

describe.skipIf(url === undefined)('mqtt.js on a server', () => {
  vitestKit.useRealRun({
    package: '@leyyo/mqtt-js',
    target: 'Eclipse Mosquitto 2 (eclipse-mosquitto:2)',
    kind: 'container',
  });
  mqttSuite(3, async (prefix) => {
    const mqtt = MqttJs.create(prefix)
      .configure({
        url: url ?? '',
        username: env['username'],
        password: env['password'],
      })
      .attach();
    await mqtt.connect();
    return { mqtt };
  });

  describe('reconnecting', () => {
    test('[mqtt-t148] an open while the client reconnects ends that client first, and the subscribers listen on the new one', async () => {
      const prefix = `r${String(process.pid)}x${String(Date.now())}`;
      const mqtt = MqttJs.create(prefix)
        .configure({
          url: url ?? '',
          username: env['username'],
          password: env['password'],
          reconnectPeriodMs: 60_000,
        })
        .attach();
      await mqtt.connect();
      const got: unknown[] = [];
      const subscription = await mqtt.subscribe({
        filters: `${prefix}/+/telemetry`,
        handler: (message) => {
          got.push(message.data);
          return Promise.resolve();
        },
      });
      const first = mqtt.native;
      try {
        // The connection is lost; the client would reconnect only in a minute.
        first.stream.destroy();
        await vi.waitFor(() => {
          assert.equal(mqtt.isConnected, false);
        });
        // The host's probe of a connection that is down.
        await mqtt.connect();
        assert.notEqual(mqtt.native, first);
        assert.equal(first.disconnected || first.disconnecting, true);
        await mqtt.publish(`${prefix}/a1/telemetry`, { data: { id: 1 } });
        await vi.waitFor(() => {
          testMatch.same(got, [{ id: 1 }]);
        });
      } finally {
        await subscription.stop();
        await mqtt.close();
      }
    }, 30_000);
  });
});
