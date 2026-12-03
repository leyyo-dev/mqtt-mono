import { afterEach, describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
import { config, transportPolicy } from '@leyyo/core';
import { testMatch, testTool } from '@leyyo/core/testing';
import { mqtts } from '@leyyo/mqtt';
import { MQTT_JS_CONFIG, MqttJs } from '@leyyo/mqtt-js';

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
  test('[mqtt-t248] off loopback mqtt://, ws://, or mqtts:// without verification, is refused at attach in production; mqtts:// and wss:// go', () => {
    load('production');
    for (const [url, native] of [
      ['mqtt://leyyo:secret@devices.internal:1883', {}],
      ['ws://devices.internal:8080/mqtt', {}],
      ['mqtts://devices.internal:8883', { rejectUnauthorized: false }],
    ] as const) {
      assert.equal(
        testTool.codeOf(() => MqttJs.create().configure({ url }).native(native).attach()),
        'leyyo.core.transport.refused',
      );
      mqtts.$testReset();
    }
    MqttJs.create('a')
      .configure({ url: 'mqtts://devices.internal:8883', username: 'leyyo', password: 'secret' })
      .attach();
    MqttJs.create('b')
      .configure({ url: 'wss://devices.internal/mqtt' })
      .native({ ca: 'a private CA' })
      .attach();
    testMatch.same(transportPolicy.exceptions(), []);
  });

  test('[mqtt-t249] an exception with a reason is accepted in production, from the options or MQTT_JS_INSECURE_REASON', () => {
    load('production', {
      MQTT_JS_URL: 'mqtt://devices.internal:1883',
      MQTT_JS_USERNAME: 'leyyo',
      MQTT_JS_INSECURE_REASON: 'mTLS by the mesh',
    });
    const main = MqttJs.create().configure(MQTT_JS_CONFIG).attach();
    main.$leyyo.options();
    MqttJs.create('orders')
      .configure({
        url: 'ws://devices.internal:8080',
        insecure: { reason: 'legacy server on a closed network' },
      })
      .attach();
    testMatch.like(transportPolicy.exceptions(), [
      { kind: 'mqtt', name: 'main', tls: 'none', hasCredentials: true, reason: 'mTLS by the mesh' },
      {
        kind: 'mqtt',
        name: 'orders',
        hasCredentials: false,
        reason: 'legacy server on a closed network',
      },
    ]);
    assert.equal(transportPolicy.exceptions().length, 2);
    assert.equal(
      testTool.codeOf(() =>
        MqttJs.create('blank')
          .configure({ url: 'mqtt://devices.internal:1883', insecure: { reason: '' } })
          .attach(),
      ),
      'leyyo.core.transport.no-reason',
    );
  });

  test('[mqtt-t250] on loopback a plain connection goes without an exception, also from the config', () => {
    load('production', { MQTT_JS_URL: 'mqtt://leyyo:secret@127.0.0.1:1883' });
    MqttJs.create().configure(MQTT_JS_CONFIG).attach().$leyyo.options();
    MqttJs.create('local').configure({ url: 'ws://localhost:8080' }).attach();
    testMatch.same(transportPolicy.exceptions(), []);
  });
});
