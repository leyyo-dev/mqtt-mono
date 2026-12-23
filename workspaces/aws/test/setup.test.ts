import { afterEach, describe, test, vi } from 'vitest';
import { strict as assert } from 'node:assert';
import { testMatch } from '@leyyo/core/testing';
import {
  config,
  ConfigLoadError,
  envSource,
  logger,
  registry,
  Sealed,
  stereotypes,
} from '@leyyo/core';
import {
  MqttPublishRefusedError,
  MqttQuotaError,
  MqttTimeoutError,
  MqttUnavailableError,
  mqtts,
} from '@leyyo/mqtt';
import { mqttTesting } from '@leyyo/mqtt/testing';
import { MQTT_AWS_CONFIG, MqttAws, MqttAwsConfig } from '@leyyo/mqtt-aws';
import { awsCrt } from '@leyyo/mqtt-aws/sdk';
import { mqtt5 } from 'aws-crt';

/** The endpoint of the tests; nothing connects to it. */
const ENDPOINT = 'abc-ats.iot.eu-central-1.amazonaws.com';

afterEach(() => {
  mqtts.$testReset();
  config.$testReset();
  vi.unstubAllEnvs();
});

describe('setup', () => {
  test('[mqtt-t38] the client does not exist before connecting; it always has properties', () => {
    const mqtt = MqttAws.create('early').configure({ endpoint: ENDPOINT }).attach();
    assert.equal(mqtt.isConnected, false);
    assert.equal(mqtt.hasProperties, true);
    assert.equal(
      mqttTesting.codeOf(() => mqtt.native),
      'leyyo.mqtt.not-open',
    );
  });

  test('[mqtt-t39] connecting without MQTT_AWS_ENDPOINT in the config fails on the config', async () => {
    mqttTesting.loadConfig({});
    await assert.rejects(
      MqttAws.create().configure(MQTT_AWS_CONFIG).attach().connect(),
      ConfigLoadError,
    );
  });

  test('[mqtt-t40] a certificate without its key is a developer error', async () => {
    mqttTesting.loadConfig({ MQTT_AWS_ENDPOINT: ENDPOINT, MQTT_AWS_CERT_PATH: 'c.pem' });
    await assert.rejects(
      MqttAws.create().configure(MQTT_AWS_CONFIG).attach().connect(),
      testMatch.error({ code: 'leyyo.mqtt.aws.missing-key' }),
    );
  });

  test('[mqtt-t41] fails when the first attempt fails', async () => {
    const mqtt = MqttAws.create('refused')
      .configure({ endpoint: '127.0.0.1', port: 1, auth: 'none' })
      .native({ disableMetrics: true })
      .attach();
    await assert.rejects(mqtt.connect(), MqttUnavailableError);
    assert.equal(mqtt.isConnected, false);
  });

  test('[mqtt-t42] closing a connection that never opened does nothing', async () => {
    const mqtt = MqttAws.create('idle').configure({ endpoint: ENDPOINT }).attach();
    await assert.doesNotReject(mqtt.close());
  });

  test('[mqtt-t43] an attached AWS IoT connection is an `mqtt:aws`', () => {
    const mqtt = MqttAws.create('typed').configure({ endpoint: ENDPOINT }).attach();
    assert.equal(stereotypes.of(mqtt)?.kind, 'mqtt');
    assert.equal(stereotypes.of(mqtt)?.sub, 'aws');
  });

  test('[mqtt-t44] the auth x509 without a certificate is a developer error', async () => {
    const mqtt = MqttAws.create('no-cert').configure({ endpoint: ENDPOINT, auth: 'x509' }).attach();
    await assert.rejects(mqtt.connect(), testMatch.error({ code: 'leyyo.mqtt.aws.missing-key' }));
  });
});

describe('config', () => {
  test('[mqtt-t45] the main connection reads MQTT_AWS_*, another name MQTT_AWS_<NAME>_*', () => {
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

  test('[mqtt-t46] AWS_REGION, the variable of the AWS SDK, is the alias of MQTT_AWS_REGION', () => {
    vi.stubEnv('MQTT_AWS_ENDPOINT', ENDPOINT);
    vi.stubEnv('AWS_REGION', 'eu-west-1');
    const main = MqttAws.create().configure(MQTT_AWS_CONFIG).attach();
    config.load({ sources: [envSource()] });
    assert.equal(main.$leyyo.options().region, 'eu-west-1');
  });

  test('[mqtt-t47] an auth other than x509, sigv4 or none fails on the config', () => {
    vi.stubEnv('MQTT_AWS_ENDPOINT', ENDPOINT);
    vi.stubEnv('MQTT_AWS_AUTH', 'basic');
    const main = MqttAws.create().configure(MQTT_AWS_CONFIG).attach();
    config.load({ sources: [envSource()] });
    assert.throws(() => main.$leyyo.options(), ConfigLoadError);
  });

  test('[mqtt-t48] MQTT_AWS_IS_BAGGAGE_TRUSTED turns the received baggage on; unset by default', () => {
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

describe('setup methods', () => {
  test('[mqtt-t49] .configure(...) is required and called once', () => {
    assert.equal(
      mqttTesting.codeOf(() => MqttAws.create('bare').attach()),
      'leyyo.mqtt.missing-options',
    );
    const setup = MqttAws.create('twice').configure({ endpoint: ENDPOINT });
    assert.equal(
      mqttTesting.codeOf(() => setup.configure(MQTT_AWS_CONFIG)),
      'leyyo.core.setup.repeated-option',
    );
  });

  test('[mqtt-t50] .native(...) is optional and called once', () => {
    const setup = MqttAws.create('lib').native({ disableMetrics: true });
    assert.equal(
      mqttTesting.codeOf(() => setup.native({})),
      'leyyo.core.setup.repeated-option',
    );
    const mqtt = setup.configure({ endpoint: ENDPOINT }).attach();
    testMatch.same(mqtt.$leyyo.library, { disableMetrics: true });
  });
});

describe('sealed fields', () => {
  test('[mqtt-t51] the connection fields are sealed, so a change while running never touches them; tuning fields stay open', () => {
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
      'insecure',
      'keyPath',
      'password',
      'port',
      'prefix',
      'region',
      'username',
    ]);
  });
});

describe('refusals and timeouts', () => {
  test('[mqtt-t52] a PUBACK or SUBACK refused for a quota is MqttQuotaError, an operation timeout of aws-crt MqttTimeoutError; neither marks the connection down', async () => {
    const mqtt = MqttAws.create('limits').configure({ endpoint: ENDPOINT }).attach();
    let reasonCode = 0x97;
    const inner = mqtt as unknown as {
      _client: unknown;
      _crt: unknown;
      send(topic: string, message: object): Promise<void>;
      subscribeWire(filters: readonly object[], id: number): Promise<void>;
      mapError(e: unknown, op: string): unknown;
    };
    // An open connection: its client, and aws-crt, which the open loads.
    inner._crt = awsCrt;
    inner._client = {
      publish: () => Promise.resolve({ reasonCode }),
      subscribe: () => Promise.resolve({ reasonCodes: [reasonCode] }),
    };
    const outgoing = {
      payload: Buffer.from('{}'),
      qos: 1,
      retain: false,
      contentType: 'application/json',
      headers: {},
    };
    try {
      const busy = await inner.send('devices/d-1/telemetry', outgoing).catch((e: unknown) => e);
      assert.ok(busy instanceof MqttQuotaError);
      assert.equal(busy.params['$status'], 429);
      await assert.rejects(
        inner.subscribeWire([{ filter: 'devices/+/telemetry', qos: 1 }], 1),
        MqttQuotaError,
      );
      reasonCode = 0x87;
      await assert.rejects(inner.send('devices/d-1/telemetry', outgoing), MqttPublishRefusedError);
    } finally {
      inner._client = undefined;
      inner._crt = undefined;
    }
    const late = inner.mapError(
      Object.assign(new Error('timed out'), { error_name: 'AWS_ERROR_MQTT_TIMEOUT' }),
      'publish',
    );
    assert.ok(late instanceof MqttTimeoutError);
    assert.equal(late.params['$status'], 504);
    assert.ok(
      inner.mapError(
        Object.assign(new Error('closed'), { error_name: 'AWS_ERROR_MQTT5_USER_REQUESTED_STOP' }),
        'publish',
      ) instanceof MqttUnavailableError,
    );
  });
});

describe('the expiry of a message', () => {
  test('[mqtt-t307] the expiry of a message is sent as the Message Expiry Interval of the PUBLISH; left out without one', async () => {
    const mqtt = MqttAws.create('expiry').configure({ endpoint: ENDPOINT }).attach();
    const sent: Record<string, unknown>[] = [];
    const inner = mqtt as unknown as {
      _client: unknown;
      _crt: unknown;
      send(topic: string, message: object): Promise<void>;
    };
    // An open connection: its client, and aws-crt, which the open loads.
    inner._crt = awsCrt;
    inner._client = {
      publish: (packet: Record<string, unknown>) => {
        sent.push(packet);
        return Promise.resolve({ reasonCode: 0 });
      },
    };
    const outgoing = {
      payload: Buffer.from('{}'),
      qos: 1,
      retain: false,
      contentType: 'application/json',
      headers: { deadline: '2099-01-02T03:04:05.000Z' },
    };
    try {
      await inner.send('reports/r1/asked', { ...outgoing, expirySeconds: 30 });
      await inner.send('reports/r1/asked', outgoing);
    } finally {
      inner._client = undefined;
      inner._crt = undefined;
    }
    assert.equal(sent[0]?.['messageExpiryIntervalSeconds'], 30);
    testMatch.like(sent[0], {
      userProperties: [{ name: 'deadline', value: outgoing.headers.deadline }],
    });
    assert.equal(sent[1] !== undefined && 'messageExpiryIntervalSeconds' in sent[1], false);
  });
});

describe('the health check', () => {
  test('[mqtt-t53] the health check unsubscribes from a filter no subscriber has and waits for the UNSUBACK', async () => {
    const mqtt = MqttAws.create('pinged').configure({ endpoint: ENDPOINT }).attach();
    const packets: { topicFilters: string[] }[] = [];
    const inner = mqtt as unknown as { _client: unknown; _isConnected: boolean };
    inner._client = {
      unsubscribe: (packet: { topicFilters: string[] }) => {
        packets.push(packet);
        return Promise.resolve({ reasonCodes: [0x11] });
      },
    };
    inner._isConnected = true;
    try {
      await mqtt.ping();
    } finally {
      inner._client = undefined;
      inner._isConnected = false;
    }
    assert.equal(packets.length, 1);
    assert.ok(packets[0]?.topicFilters[0]?.startsWith('leyyo/ping/'));
  });
});

describe('failures of the client itself', () => {
  test("[mqtt-t54] an error event of aws-crt is logged from the client's creation on, never thrown", async () => {
    const seen: number[] = [];
    const start = vi.spyOn(mqtt5.Mqtt5Client.prototype, 'start').mockImplementation(function (
      this: mqtt5.Mqtt5Client,
    ) {
      seen.push(this.listenerCount('error'));
      // A failure of the native part, then the first attempt fails.
      this.emit('error', new Error('napi failure'));
      this.emit('connectionFailure', { error: new Error('refused') });
    });
    const stop = vi.spyOn(mqtt5.Mqtt5Client.prototype, 'stop').mockImplementation(() => undefined);
    const lines = logger.$testCapture();
    try {
      const mqtt = MqttAws.create('crt-failure')
        .configure({ endpoint: '127.0.0.1', auth: 'none' })
        .native({ disableMetrics: true })
        .attach();
      await assert.rejects(mqtt.connect(), MqttUnavailableError);
      testMatch.same(seen, [1]);
      assert.equal(
        lines.some((l) => l.message === 'an AWS IoT client failed'),
        true,
      );
    } finally {
      start.mockRestore();
      stop.mockRestore();
      logger.$testReset();
    }
  });
});
