import { afterEach, describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
import { config, transportPolicy } from '@leyyo/core';
import { testMatch, testTool } from '@leyyo/core/testing';
import { mqtts } from '@leyyo/mqtt';
import { MQTT_AWS_CONFIG, MqttAws } from '@leyyo/mqtt-aws';

/** The endpoint of the tests; nothing connects to it. */
const ENDPOINT = 'abc-ats.iot.eu-central-1.amazonaws.com';

afterEach(() => {
  mqtts.$testReset();
  config.$testReset();
  transportPolicy.$testReset();
});

/** Loads a config of `environment` with `env`. */
function load(environment: string, env: Record<string, string> = {}): void {
  config.load({ sources: [testTool.source({ DEPLOY_ENV: environment, ...env })] });
}

describe('transport policy (common-1660)', () => {
  test('[mqtt-t251] off loopback the auth none (plain MQTT on 1883) is refused at attach in production; sigv4, x509 and none with a tlsCtx go', () => {
    load('production');
    assert.equal(
      testTool.codeOf(() =>
        MqttAws.create()
          .configure({ endpoint: ENDPOINT, auth: 'none', username: 'leyyo', password: 'secret' })
          .attach(),
      ),
      'leyyo.core.transport.refused',
    );
    MqttAws.create('sigv4').configure({ endpoint: ENDPOINT }).attach();
    MqttAws.create('x509')
      .configure({ endpoint: ENDPOINT, certPath: '/certs/device.pem', keyPath: '/certs/key.pem' })
      .attach();
    MqttAws.create('own-tls')
      .configure({ endpoint: ENDPOINT, auth: 'none' })
      .native({ tlsCtx: {} as never })
      .attach();
    testMatch.same(transportPolicy.exceptions(), []);
  });

  test('[mqtt-t252] an exception with a reason is accepted in production, from the options or MQTT_AWS_INSECURE_REASON', () => {
    load('production', {
      MQTT_AWS_ENDPOINT: 'mqtt.internal',
      MQTT_AWS_AUTH: 'none',
      MQTT_AWS_PASSWORD: 'secret',
      MQTT_AWS_INSECURE_REASON: 'mTLS by the mesh',
    });
    MqttAws.create().configure(MQTT_AWS_CONFIG).attach().$leyyo.options();
    MqttAws.create('orders')
      .configure({
        endpoint: 'mqtt.internal',
        auth: 'none',
        port: 1884,
        insecure: { reason: 'legacy server on a closed network' },
      })
      .attach();
    testMatch.like(transportPolicy.exceptions(), [
      {
        kind: 'mqtt-aws',
        name: 'main',
        address: 'mqtt.internal:1883',
        tls: 'none',
        hasCredentials: true,
        reason: 'mTLS by the mesh',
      },
      { kind: 'mqtt-aws', name: 'orders', address: 'mqtt.internal:1884', hasCredentials: false },
    ]);
    assert.equal(transportPolicy.exceptions().length, 2);
    assert.equal(
      testTool.codeOf(() =>
        MqttAws.create('blank')
          .configure({ endpoint: 'mqtt.internal', auth: 'none', insecure: { reason: '' } })
          .attach(),
      ),
      'leyyo.core.transport.no-reason',
    );
  });

  test('[mqtt-t253] on loopback the auth none goes without an exception, also from the config', () => {
    load('production', { MQTT_AWS_ENDPOINT: '127.0.0.1', MQTT_AWS_AUTH: 'none' });
    MqttAws.create().configure(MQTT_AWS_CONFIG).attach().$leyyo.options();
    MqttAws.create('local').configure({ endpoint: 'localhost', auth: 'none' }).attach();
    testMatch.same(transportPolicy.exceptions(), []);
  });
});
