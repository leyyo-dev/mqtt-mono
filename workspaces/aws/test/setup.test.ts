import { afterEach, describe, test, vi } from 'vitest';
import { strict as assert } from 'node:assert';
import { testMatch } from '@leyyo/core/testing';
import { config, ConfigLoadError, envSource, registry, Sealed, stereotypes } from '@leyyo/core';
import { MqttUnavailableError, mqtts } from '@leyyo/mqtt';
import { mqttTesting } from '@leyyo/mqtt/testing';
import { MQTT_AWS_CONFIG, MqttAws, MqttAwsConfig } from '@leyyo/mqtt-aws';

/** The endpoint of the tests; nothing connects to it. */
const ENDPOINT = 'abc-ats.iot.eu-central-1.amazonaws.com';

afterEach(() => {
  mqtts.$testReset();
  config.$testReset();
  vi.unstubAllEnvs();
});

describe('[3.1] setup', () => {
  test('[3.1.1] the client does not exist before connecting; it always has properties', () => {
    const mqtt = MqttAws.create('early').configure({ endpoint: ENDPOINT }).attach();
    assert.equal(mqtt.isConnected, false);
    assert.equal(mqtt.hasProperties, true);
    assert.equal(
      mqttTesting.codeOf(() => mqtt.native),
      'leyyo.mqtt.not-open',
    );
  });

  test('[3.1.2] connecting without MQTT_AWS_ENDPOINT in the config fails on the config', async () => {
    mqttTesting.loadConfig({});
    await assert.rejects(
      MqttAws.create().configure(MQTT_AWS_CONFIG).attach().connect(),
      ConfigLoadError,
    );
  });

  test('[3.1.3] a certificate without its key is a developer error', async () => {
    mqttTesting.loadConfig({ MQTT_AWS_ENDPOINT: ENDPOINT, MQTT_AWS_CERT_PATH: 'c.pem' });
    await assert.rejects(
      MqttAws.create().configure(MQTT_AWS_CONFIG).attach().connect(),
      testMatch.error({ code: 'leyyo.mqtt.aws.missing-key' }),
    );
  });

  test('[3.1.4] fails when the first attempt fails', async () => {
    const mqtt = MqttAws.create('refused')
      .configure({ endpoint: '127.0.0.1', port: 1, auth: 'none' })
      .native({ disableMetrics: true })
      .attach();
    await assert.rejects(mqtt.connect(), MqttUnavailableError);
    assert.equal(mqtt.isConnected, false);
  });

  test('[3.1.5] closing a connection that never opened does nothing', async () => {
    const mqtt = MqttAws.create('idle').configure({ endpoint: ENDPOINT }).attach();
    await assert.doesNotReject(mqtt.close());
  });

  test('[3.1.6] an attached AWS IoT connection is an `mqtt:aws`', () => {
    const mqtt = MqttAws.create('typed').configure({ endpoint: ENDPOINT }).attach();
    assert.equal(stereotypes.of(mqtt)?.kind, 'mqtt');
    assert.equal(stereotypes.of(mqtt)?.sub, 'aws');
  });

  test('[3.1.7] the auth x509 without a certificate is a developer error', async () => {
    const mqtt = MqttAws.create('no-cert').configure({ endpoint: ENDPOINT, auth: 'x509' }).attach();
    await assert.rejects(mqtt.connect(), testMatch.error({ code: 'leyyo.mqtt.aws.missing-key' }));
  });
});

describe('[3.2] config', () => {
  test('[3.2.1] the main connection reads MQTT_AWS_*, another name MQTT_AWS_<NAME>_*', () => {
    vi.stubEnv('MQTT_AWS_ENDPOINT', ENDPOINT);
    vi.stubEnv('MQTT_AWS_CLIENT_ID', 'thing-1');
    vi.stubEnv('MQTT_AWS_CERT_PATH', 'cert.pem');
    vi.stubEnv('MQTT_AWS_KEY_PATH', 'key.pem');
    vi.stubEnv('MQTT_AWS_THINGS_ENDPOINT', '127.0.0.1');
    vi.stubEnv('MQTT_AWS_THINGS_PORT', '1883');
    vi.stubEnv('MQTT_AWS_THINGS_AUTH', 'none');
    vi.stubEnv('MQTT_AWS_THINGS_PASSWORD', 'secret');
    const main = MqttAws.create().configure(MQTT_AWS_CONFIG).attach();
    const things = MqttAws.create('things').configure(MQTT_AWS_CONFIG).attach();
    config.load({ sources: [envSource()] });
    testMatch.like(main.$leyyo.options(), {
      endpoint: ENDPOINT,
      clientId: 'thing-1',
      certPath: 'cert.pem',
      keyPath: 'key.pem',
    });
    testMatch.like(things.$leyyo.options(), {
      endpoint: '127.0.0.1',
      port: 1883,
      auth: 'none',
      password: 'secret',
    });
    assert.equal(things.$leyyo.options().clientId, undefined);
  });

  test('[3.2.2] AWS_REGION, the variable of the AWS SDK, is the alias of MQTT_AWS_REGION', () => {
    vi.stubEnv('MQTT_AWS_ENDPOINT', ENDPOINT);
    vi.stubEnv('AWS_REGION', 'eu-west-1');
    const main = MqttAws.create().configure(MQTT_AWS_CONFIG).attach();
    config.load({ sources: [envSource()] });
    assert.equal(main.$leyyo.options().region, 'eu-west-1');
  });

  test('[3.2.3] an auth other than x509, sigv4 or none fails on the config', () => {
    vi.stubEnv('MQTT_AWS_ENDPOINT', ENDPOINT);
    vi.stubEnv('MQTT_AWS_AUTH', 'basic');
    const main = MqttAws.create().configure(MQTT_AWS_CONFIG).attach();
    config.load({ sources: [envSource()] });
    assert.throws(() => main.$leyyo.options(), ConfigLoadError);
  });

  test('[3.2.4] MQTT_AWS_IS_BAGGAGE_TRUSTED turns the received baggage on; off by default', () => {
    vi.stubEnv('MQTT_AWS_ENDPOINT', ENDPOINT);
    vi.stubEnv('MQTT_AWS_TRUSTED_ENDPOINT', ENDPOINT);
    vi.stubEnv('MQTT_AWS_TRUSTED_IS_BAGGAGE_TRUSTED', 'true');
    const main = MqttAws.create().configure(MQTT_AWS_CONFIG).attach();
    const trusted = MqttAws.create('trusted').configure(MQTT_AWS_CONFIG).attach();
    config.load({ sources: [envSource()] });
    assert.equal(main.$leyyo.options().isBaggageTrusted, undefined);
    assert.equal(trusted.$leyyo.options().isBaggageTrusted, true);
  });
});

describe('[3.3] setup methods', () => {
  test('[3.3.1] .configure(...) is required and called once', () => {
    assert.equal(
      mqttTesting.codeOf(() => MqttAws.create('bare').attach()),
      'leyyo.mqtt.missing-options',
    );
    const setup = MqttAws.create('twice').configure({ endpoint: ENDPOINT });
    assert.equal(
      mqttTesting.codeOf(() => setup.configure(MQTT_AWS_CONFIG)),
      'leyyo.mqtt.repeated-option',
    );
  });

  test('[3.3.2] .native(...) is optional and called once', () => {
    const setup = MqttAws.create('lib').native({ disableMetrics: true });
    assert.equal(
      mqttTesting.codeOf(() => setup.native({})),
      'leyyo.mqtt.repeated-option',
    );
    const mqtt = setup.configure({ endpoint: ENDPOINT }).attach();
    testMatch.same(mqtt.$leyyo.library, { disableMetrics: true });
  });
});

describe('[3.4] sealed fields', () => {
  test('[3.4.1] the connection fields are sealed, so a change while running never touches them; tuning fields stay open', () => {
    const sealed = registry
      .decoratorsOf(MqttAwsConfig, { def: registry.get(Sealed) })
      .map((e) => e.member)
      .sort();
    testMatch.same(sealed, [
      'auth',
      'caPath',
      'certPath',
      'clientId',
      'endpoint',
      'keyPath',
      'password',
      'port',
      'prefix',
      'region',
      'username',
    ]);
  });
});
