import { describe, test, vi } from 'vitest';
import { strict as assert } from 'node:assert';
import { testTool } from '@leyyo/core/testing';
import { mqttSuite } from '@leyyo/mqtt-testing';
import { MqttAws, MqttAwsAuthItems, type MqttAwsAuth } from '@leyyo/mqtt-aws';
import { vitestKit } from '@leyyo/test/vitest';

// The client of aws-crt against a server when MQTT_AWS_ENDPOINT is set; skipped otherwise. With
// MQTT_AWS_AUTH=none, MQTT_AWS_PORT=31883 and MQTT_AWS_USERNAME / MQTT_AWS_PASSWORD it runs against a
// plain MQTT 5 server (`ly-mosquitto`); AWS IoT itself needs an account.
const env = testTool.envOf('MQTT_AWS');
const endpoint = env['endpoint'];
const auth = MqttAwsAuthItems.find((a) => a === env['auth']) satisfies MqttAwsAuth | undefined;

describe.skipIf(endpoint === undefined)('aws-crt on a server', () => {
  vitestKit.useRealRun({
    package: '@leyyo/mqtt-aws',
    target: auth === 'none' ? 'Eclipse Mosquitto 2 (eclipse-mosquitto:2)' : 'AWS IoT Core',
    kind: auth === 'none' ? 'emulator' : 'account',
  });
  mqttSuite(2, async (prefix) => {
    const port = env['port'];
    const mqtt = MqttAws.create(prefix)
      .configure({
        endpoint: endpoint ?? '',
        auth,
        port: port === undefined ? undefined : Number(port),
        username: env['username'],
        password: env['password'],
      })
      .native({ disableMetrics: true })
      .attach();
    await mqtt.connect();
    return { mqtt };
  });

  describe('reconnecting', () => {
    /** A connection of its own on the server of the run. */
    function create(name: string): MqttAws {
      const port = env['port'];
      return MqttAws.create(name)
        .configure({
          endpoint: endpoint ?? '',
          auth,
          port: port === undefined ? undefined : Number(port),
          username: env['username'],
          password: env['password'],
        })
        .native({ disableMetrics: true })
        .attach();
    }

    test('[mqtt-t36] a reconnect into a new session subscribes the subscribers again', async () => {
      const prefix = `s${String(process.pid)}x${String(Date.now())}`;
      const mqtt = create(prefix);
      await mqtt.connect();
      const subscribe = vi.spyOn(
        mqtt as unknown as { subscribeWire: (...args: unknown[]) => Promise<void> },
        'subscribeWire',
      );
      const subscription = await mqtt.subscribe({
        filters: `${prefix}/+/telemetry`,
        handler: () => Promise.resolve(),
      });
      try {
        assert.equal(subscribe.mock.calls.length, 1);
        // The client tells that it connected again, into a session the server did not keep.
        mqtt.native.emit('connectionSuccess', {
          connack: { sessionPresent: false },
          settings: {},
        });
        await vi.waitFor(() => {
          assert.equal(subscribe.mock.calls.length, 2);
        });
      } finally {
        await subscription.stop();
        await mqtt.close();
      }
    }, 30_000);

    test('[mqtt-t37] an open while the client reconnects ends that client first', async () => {
      const prefix = `o${String(process.pid)}x${String(Date.now())}`;
      const mqtt = create(prefix);
      await mqtt.connect();
      const first = mqtt.native;
      const stop = vi.spyOn(first, 'stop');
      try {
        // Taken as lost, as while the client reconnects on its own.
        (mqtt as unknown as { _isConnected: boolean })._isConnected = false;
        await mqtt.connect();
        assert.notEqual(mqtt.native, first);
        assert.ok(stop.mock.calls.length > 0);
        assert.equal(mqtt.isConnected, true);
      } finally {
        await mqtt.close();
      }
    }, 30_000);
  });
});
