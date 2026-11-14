import { afterEach, describe, expect, it, vi } from 'vitest';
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
  it('[3.1.1] the client does not exist before connecting; it always has properties', () => {
    const mqtt = MqttAws.create('early').configure({ endpoint: ENDPOINT }).attach();
    expect(mqtt.isConnected).toBe(false);
    expect(mqtt.hasProperties).toBe(true);
    expect(mqttTesting.codeOf(() => mqtt.native)).toBe('leyyo.mqtt.not-open');
  });

  it('[3.1.2] connecting without MQTT_AWS_ENDPOINT in the config fails on the config', async () => {
    mqttTesting.loadConfig({});
    await expect(MqttAws.create().configure(MQTT_AWS_CONFIG).attach().connect()).rejects.toThrow(
      ConfigLoadError,
    );
  });

  it('[3.1.3] a certificate without its key is a developer error', async () => {
    mqttTesting.loadConfig({ MQTT_AWS_ENDPOINT: ENDPOINT, MQTT_AWS_CERT_PATH: 'c.pem' });
    await expect(MqttAws.create().configure(MQTT_AWS_CONFIG).attach().connect()).rejects.toThrow(
      expect.objectContaining({ code: 'leyyo.mqtt.aws.missing-key' }),
    );
  });

  it('[3.1.4] fails when the first attempt fails', async () => {
    const mqtt = MqttAws.create('refused')
      .configure({ endpoint: '127.0.0.1', port: 1, auth: 'none' })
      .native({ disableMetrics: true })
      .attach();
    await expect(mqtt.connect()).rejects.toThrow(MqttUnavailableError);
    expect(mqtt.isConnected).toBe(false);
  });

  it('[3.1.5] closing a connection that never opened does nothing', async () => {
    const mqtt = MqttAws.create('idle').configure({ endpoint: ENDPOINT }).attach();
    await expect(mqtt.close()).resolves.toBeUndefined();
  });

  it('[3.1.6] an attached AWS IoT connection is an `mqtt:aws`', () => {
    const mqtt = MqttAws.create('typed').configure({ endpoint: ENDPOINT }).attach();
    expect(stereotypes.of(mqtt)?.kind).toBe('mqtt');
    expect(stereotypes.of(mqtt)?.sub).toBe('aws');
  });

  it('[3.1.7] the auth x509 without a certificate is a developer error', async () => {
    const mqtt = MqttAws.create('no-cert').configure({ endpoint: ENDPOINT, auth: 'x509' }).attach();
    await expect(mqtt.connect()).rejects.toThrow(
      expect.objectContaining({ code: 'leyyo.mqtt.aws.missing-key' }),
    );
  });
});

describe('[3.2] config', () => {
  it('[3.2.1] the main connection reads MQTT_AWS_*, another name MQTT_AWS_<NAME>_*', () => {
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
    expect(main.$leyyo.options()).toMatchObject({
      endpoint: ENDPOINT,
      clientId: 'thing-1',
      certPath: 'cert.pem',
      keyPath: 'key.pem',
    });
    expect(things.$leyyo.options()).toMatchObject({
      endpoint: '127.0.0.1',
      port: 1883,
      auth: 'none',
      password: 'secret',
    });
    expect(things.$leyyo.options().clientId).toBeUndefined();
  });

  it('[3.2.2] AWS_REGION, the variable of the AWS SDK, is the alias of MQTT_AWS_REGION', () => {
    vi.stubEnv('MQTT_AWS_ENDPOINT', ENDPOINT);
    vi.stubEnv('AWS_REGION', 'eu-west-1');
    const main = MqttAws.create().configure(MQTT_AWS_CONFIG).attach();
    config.load({ sources: [envSource()] });
    expect(main.$leyyo.options().region).toBe('eu-west-1');
  });

  it('[3.2.3] an auth other than x509, sigv4 or none fails on the config', () => {
    vi.stubEnv('MQTT_AWS_ENDPOINT', ENDPOINT);
    vi.stubEnv('MQTT_AWS_AUTH', 'basic');
    const main = MqttAws.create().configure(MQTT_AWS_CONFIG).attach();
    config.load({ sources: [envSource()] });
    expect(() => main.$leyyo.options()).toThrow(ConfigLoadError);
  });

  it('[3.2.4] MQTT_AWS_IS_BAGGAGE_TRUSTED turns the received baggage on; off by default', () => {
    vi.stubEnv('MQTT_AWS_ENDPOINT', ENDPOINT);
    vi.stubEnv('MQTT_AWS_TRUSTED_ENDPOINT', ENDPOINT);
    vi.stubEnv('MQTT_AWS_TRUSTED_IS_BAGGAGE_TRUSTED', 'true');
    const main = MqttAws.create().configure(MQTT_AWS_CONFIG).attach();
    const trusted = MqttAws.create('trusted').configure(MQTT_AWS_CONFIG).attach();
    config.load({ sources: [envSource()] });
    expect(main.$leyyo.options().isBaggageTrusted).toBeUndefined();
    expect(trusted.$leyyo.options().isBaggageTrusted).toBe(true);
  });
});

describe('[3.3] setup methods', () => {
  it('[3.3.1] .configure(...) is required and called once', () => {
    expect(mqttTesting.codeOf(() => MqttAws.create('bare').attach())).toBe(
      'leyyo.mqtt.missing-options',
    );
    const setup = MqttAws.create('twice').configure({ endpoint: ENDPOINT });
    expect(mqttTesting.codeOf(() => setup.configure(MQTT_AWS_CONFIG))).toBe(
      'leyyo.mqtt.repeated-option',
    );
  });

  it('[3.3.2] .native(...) is optional and called once', () => {
    const setup = MqttAws.create('lib').native({ disableMetrics: true });
    expect(mqttTesting.codeOf(() => setup.native({}))).toBe('leyyo.mqtt.repeated-option');
    const mqtt = setup.configure({ endpoint: ENDPOINT }).attach();
    expect(mqtt.$leyyo.library).toEqual({ disableMetrics: true });
  });
});

describe('[3.4] sealed fields', () => {
  it('[3.4.1] the connection fields are sealed, so a change while running never touches them; tuning fields stay open', () => {
    const sealed = registry
      .decoratorsOf(MqttAwsConfig, { def: registry.get(Sealed) })
      .map((e) => e.member)
      .sort();
    expect(sealed).toEqual([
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
