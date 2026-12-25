import { afterAll, afterEach, beforeAll, describe, onTestFinished, test, vi } from 'vitest';
import { strict as assert } from 'node:assert';
import {
  config,
  ConfigLoadError,
  logger,
  registry,
  Sealed,
  sourceHookTool,
  type SourceOpened,
  stereotypes,
} from '@leyyo/core';
import { testMatch, testTool } from '@leyyo/core/testing';
import {
  MqttAuthenticationError,
  MqttPublishRefusedError,
  MqttQuotaError,
  MqttSubscriptionRefusedError,
  MqttUnavailableError,
  mqtts,
} from '@leyyo/mqtt';
import { mqttTesting } from '@leyyo/mqtt/testing';
import { AedesProvider } from '@leyyo/mqtt-aedes';
import { MQTT_JS_CONFIG, MqttJs, MqttJsConfig } from '@leyyo/mqtt-js';
import { ErrorWithReasonCode, ErrorWithSubackPacket } from 'mqtt';

let url = '';
const broker = AedesProvider.create()
  .aedes({
    authorizeSubscribe: (_client, subscription, done) => {
      done(null, subscription.topic.startsWith('secret/') ? null : subscription);
    },
  })
  .broker({ port: 0, host: '127.0.0.1' })
  .attach();

beforeAll(async () => {
  const { port } = await broker.listen();
  url = `mqtt://127.0.0.1:${String(port)}`;
});

afterAll(async () => {
  await broker.close();
});

afterEach(() => {
  mqtts.$testReset();
  config.$testReset();
  logger.$testReset();
});

describe('setup', () => {
  test('[mqtt-t149] the client does not exist before connecting', () => {
    const mqtt = MqttJs.create('early').configure({ url: 'mqtt://127.0.0.1:1' }).attach();
    assert.equal(mqtt.isConnected, false);
    assert.equal(mqtt.hasProperties, true);
    assert.equal(
      mqttTesting.codeOf(() => mqtt.native),
      'leyyo.mqtt.not-open',
    );
  });

  test('[mqtt-t150] connecting without MQTT_JS_URL in the config fails on the config', async () => {
    mqttTesting.loadConfig();
    await assert.rejects(
      MqttJs.create().configure(MQTT_JS_CONFIG).attach().connect(),
      ConfigLoadError,
    );
  });

  test('[mqtt-t151] reads MQTT_JS_URL, and fails when the first attempt fails', async () => {
    const values: Readonly<Record<string, string>> = {
      MQTT_JS_URL: 'mqtt://127.0.0.1:1',
      MQTT_JS_PROTOCOL_VERSION: '4',
      MQTT_JS_RECONNECT_PERIOD_MS: '0',
    };
    config.load({
      sources: [{ name: 'test', keys: () => Object.keys(values), get: (k) => values[k] }],
    });
    await assert.rejects(
      MqttJs.create().configure(MQTT_JS_CONFIG).attach().connect(),
      MqttUnavailableError,
    );
  });

  test('[mqtt-t152] closing a connection that never opened does nothing', async () => {
    const mqtt = MqttJs.create('idle').configure({ url: 'mqtt://127.0.0.1:1' }).attach();
    await assert.doesNotReject(mqtt.close());
  });

  test('[mqtt-t153] an attached MQTT.js connection is an `mqtt:js`', () => {
    const mqtt = MqttJs.create('typed').configure({ url: 'mqtt://127.0.0.1:1' }).attach();
    assert.equal(stereotypes.of(mqtt)?.kind, 'mqtt');
    assert.equal(stereotypes.of(mqtt)?.sub, 'js');
  });
});

describe('the server', () => {
  test('[mqtt-t154] a refused subscription is a MqttSubscriptionRefusedError', async () => {
    const mqtt = MqttJs.create('refusing').configure({ url, protocolVersion: 4 }).attach();
    await mqtt.connect();
    onTestFinished(() => mqtt.close());
    await assert.rejects(
      mqtt.subscribe({ filters: 'secret/keys', handler: () => Promise.resolve() }),
      MqttSubscriptionRefusedError,
    );
  });

  test('[mqtt-t155] a message is acknowledged once its handler ran', async () => {
    const mqtt = MqttJs.create('acking').configure({ url, protocolVersion: 4 }).attach();
    await mqtt.connect();
    onTestFinished(() => mqtt.close());
    const events: string[] = [];
    broker.native.on('ack', () => events.push('ack'));
    await mqtt.subscribe({
      filters: 'orders/order-created',
      handler: async () => {
        await testTool.settle(30);
        events.push('handled');
      },
    });
    await new Promise<void>((resolve) => {
      broker.native.publish(
        {
          cmd: 'publish',
          topic: 'orders/order-created',
          payload: '1',
          qos: 1,
          retain: false,
          dup: false,
        },
        () => {
          resolve();
        },
      );
    });
    await vi.waitFor(
      () => {
        assert.equal(events.length, 2);
      },
      { timeout: 2000, interval: 10 },
    );
    testMatch.same(events, ['handled', 'ack']);
  });
});

describe('config', () => {
  test('[mqtt-t156] the main connection reads MQTT_JS_*, another name MQTT_JS_<NAME>_*', () => {
    const main = MqttJs.create().configure(MQTT_JS_CONFIG).attach();
    const devices = MqttJs.create('devices').configure(MQTT_JS_CONFIG).attach();
    config.load({
      sources: [
        testTool.source({
          MQTT_JS_URL: 'mqtt://localhost:1883',
          MQTT_JS_USERNAME: 'leyyo',
          MQTT_JS_PASSWORD: 'secret',
          MQTT_JS_PROTOCOL_VERSION: '4',
          MQTT_JS_DEVICES_URL: 'mqtts://devices:8883',
          MQTT_JS_DEVICES_CLIENT_ID: 'gateway',
          MQTT_JS_DEVICES_PREFIX: 'prod',
          MQTT_JS_DEVICES_RETIRED_FILTERS: '$share/workers/prod/jobs/+;prod/old/#',
        }),
      ],
    });
    testMatch.like(main.$leyyo.options(), {
      url: 'mqtt://localhost:1883',
      username: 'leyyo',
      password: 'secret',
      protocolVersion: 4,
    });
    assert.equal(main.hasProperties, false);
    testMatch.like(devices.$leyyo.options(), {
      url: 'mqtts://devices:8883',
      clientId: 'gateway',
      prefix: 'prod',
      retiredFilters: ['$share/workers/prod/jobs/+', 'prod/old/#'],
    });
    assert.equal(devices.$leyyo.options().username, undefined);
  });

  test('[mqtt-t157] MQTTJS_SOCKS_PROXY, the variable of MQTT.js, is the alias of MQTT_JS_SOCKS_PROXY', () => {
    const main = MqttJs.create().configure(MQTT_JS_CONFIG).attach();
    config.load({
      sources: [
        testTool.source({
          MQTT_JS_URL: 'mqtt://localhost:1883',
          MQTTJS_SOCKS_PROXY: 'socks5://proxy:1080',
        }),
      ],
    });
    assert.equal(main.$leyyo.options().socksProxy, 'socks5://proxy:1080');
  });

  test('[mqtt-t158] the token, the config class and an arrow returning it read the same section', () => {
    const main = MqttJs.create().configure(MqttJsConfig).attach();
    const a = MqttJs.create('a')
      .configure(() => MqttJsConfig)
      .attach();
    const b = MqttJs.create('b').configure(MQTT_JS_CONFIG).attach();
    config.load({
      sources: [
        testTool.source({
          MQTT_JS_URL: 'mqtt://localhost:1883',
          MQTT_JS_A_URL: 'mqtt://localhost:1884',
          MQTT_JS_B_URL: 'mqtt://localhost:1885',
        }),
      ],
    });
    testMatch.same(
      [main, a, b].map((m) => m.$leyyo.options().url),
      ['mqtt://localhost:1883', 'mqtt://localhost:1884', 'mqtt://localhost:1885'],
    );
  });

  test('[mqtt-t159] a topic prefix of the config that is not kebab-case is a developer error', () => {
    const main = MqttJs.create().configure(MQTT_JS_CONFIG).attach();
    config.load({
      sources: [testTool.source({ MQTT_JS_URL: 'mqtt://localhost:1883', MQTT_JS_PREFIX: 'a/b' })],
    });
    assert.equal(
      mqttTesting.codeOf(() => main.$leyyo.options()),
      'leyyo.mqtt.invalid-prefix',
    );
  });

  test('[mqtt-t160] the url is a secret: it may hold a password, so it is cleared from its source after the load', () => {
    const main = MqttJs.create().configure(MQTT_JS_CONFIG).attach();
    const source = testTool.source({ MQTT_JS_URL: 'mqtts://leyyo:secret@devices:8883' });
    config.load({ sources: [source] });
    assert.equal(main.$leyyo.options().url, 'mqtts://leyyo:secret@devices:8883');
    testMatch.same(source.cleared, ['MQTT_JS_URL']);
  });

  test('[mqtt-t161] MQTT_JS_IS_BAGGAGE_TRUSTED turns the received baggage on; unset by default', () => {
    const main = MqttJs.create().configure(MQTT_JS_CONFIG).attach();
    const trusted = MqttJs.create('trusted').configure(MQTT_JS_CONFIG).attach();
    config.load({
      sources: [
        testTool.source({
          MQTT_JS_URL: 'mqtt://localhost:1883',
          MQTT_JS_TRUSTED_URL: 'mqtt://localhost:1886',
          MQTT_JS_TRUSTED_IS_BAGGAGE_TRUSTED: 'true',
        }),
      ],
    });
    assert.equal(main.$leyyo.options().isBaggageTrusted, undefined);
    assert.equal(trusted.$leyyo.options().isBaggageTrusted, true);
  });
});

describe('setup methods', () => {
  test('[mqtt-t162] .configure(...) is required and called once', () => {
    assert.equal(
      mqttTesting.codeOf(() => MqttJs.create('bare').attach()),
      'leyyo.mqtt.missing-options',
    );
    const setup = MqttJs.create('twice').configure({ url });
    assert.equal(
      mqttTesting.codeOf(() => setup.configure(MQTT_JS_CONFIG)),
      'leyyo.core.setup.repeated-option',
    );
  });

  test('[mqtt-t163] .native(...) is optional and called once', () => {
    const setup = MqttJs.create('lib').native({ keepalive: 5 });
    assert.equal(
      mqttTesting.codeOf(() => setup.native({ keepalive: 10 })),
      'leyyo.core.setup.repeated-option',
    );
    testMatch.same(setup.configure({ url }).attach().$leyyo.library, { keepalive: 5 });
  });

  test('[mqtt-t164] the options win over .native(...), the URL over its host and port', async () => {
    const mqtt = MqttJs.create('merged')
      .configure({ url, protocolVersion: 4, clientId: 'own' })
      .native({ clientId: 'lib', host: 'elsewhere', port: 1, keepalive: 5 })
      .attach();
    await mqtt.connect();
    onTestFinished(() => mqtt.close());
    testMatch.like(mqtt.native.options, {
      clientId: 'own',
      hostname: '127.0.0.1',
      keepalive: 5,
      protocolVersion: 4,
    });
  });

  test('[mqtt-t165] a protocol version other than 3, 4 or 5 is a developer error', async () => {
    const mqtt = MqttJs.create('v6')
      .configure({ url, protocolVersion: 6 as 5 })
      .attach();
    await assert.rejects(
      mqtt.connect(),
      testMatch.error({ code: 'leyyo.mqtt.js.invalid-protocol-version' }),
    );
  });

  test('[mqtt-t166] every field of .native(...) that the options or the URL override is warned once', async () => {
    const mqtt = MqttJs.create('warned')
      .configure({ url, protocolVersion: 4, clientId: 'own' })
      .native({ clientId: 'lib', host: 'elsewhere', keepalive: 5 })
      .attach();
    const lines = logger.$testCapture();
    await mqtt.connect();
    onTestFinished(() => mqtt.close());
    testMatch.same(
      lines
        .filter((l) => l.message === 'an option of .native(...) is overridden by the options')
        .map((l) => l.fields?.['option']),
      ['clientId', 'host'],
    );
  });
});

describe('hooks', () => {
  test('[mqtt-t167] a @Secret field given in options goes out as a digest, never in clear', async () => {
    const key = { id: 'k1', secret: 'hook-key' };
    const opened: SourceOpened[] = [];
    mqtts.hook({ opened: (e) => void opened.push(e) }, { digestKey: key });
    const mqtt = MqttJs.create('hooked')
      .configure({ url, protocolVersion: 4, username: 'ada', password: 'Foobar123!!' })
      .attach();
    await mqtt.connect();
    await mqtt.close();
    await testTool.settle(0);
    testMatch.like(opened[0], {
      area: 'mqtt',
      tech: 'js',
      name: 'hooked',
      given: 'options',
      fields: { username: 'ada' },
    });
    // The url is a secret too: it may carry the user and the password.
    testMatch.same(opened[0]?.fields['url'], sourceHookTool.digest(url, key));
    testMatch.same(opened[0]?.fields['password'], sourceHookTool.digest('Foobar123!!', key));
    assert.ok(!JSON.stringify(opened).includes('Foobar123'));
  });
});

describe('sealed fields', () => {
  test('[mqtt-t168] the connection fields are sealed, so a change while running never touches them; tuning fields stay open', () => {
    const sealed = registry
      .decoratorsOf(MqttJsConfig, { def: registry.get(Sealed) })
      .map((e) => e.member)
      .sort();
    testMatch.same(sealed, [
      'clean',
      'clientId',
      'insecure',
      'password',
      'prefix',
      'protocolVersion',
      'socksProxy',
      'url',
      'username',
    ]);
  });
});

describe('the expiry of a message', () => {
  test('[mqtt-t306] the expiry of a message is sent as the Message Expiry Interval of the PUBLISH on MQTT 5; left out without one, and nothing is sent on MQTT 3.1.1', async () => {
    const sent: { properties?: Record<string, unknown> }[] = [];
    const client = {
      publishAsync: (_topic: string, _payload: unknown, options: object) => {
        sent.push(options);
        return Promise.resolve();
      },
    };
    const outgoing = {
      payload: Buffer.from('{}'),
      qos: 0,
      retain: false,
      contentType: 'application/json',
      headers: { deadline: '2099-01-02T03:04:05.000Z' },
    };
    for (const protocolVersion of [5, 4] as const) {
      const js = MqttJs.create(`expiry-${String(protocolVersion)}`)
        .configure({ url: 'mqtt://localhost:1', protocolVersion })
        .attach();
      const inner = js as unknown as {
        _client: unknown;
        send(topic: string, message: object): Promise<void>;
      };
      // An open connection: its client.
      inner._client = client;
      try {
        await inner.send('reports/r1/asked', { ...outgoing, expirySeconds: 30 });
        await inner.send('reports/r1/asked', outgoing);
      } finally {
        inner._client = undefined;
      }
    }
    testMatch.same(
      sent.map((o) => o.properties),
      [
        {
          contentType: 'application/json',
          messageExpiryInterval: 30,
          userProperties: outgoing.headers,
        },
        { contentType: 'application/json', userProperties: outgoing.headers },
        undefined,
        undefined,
      ],
    );
  });
});

describe('refusals for a quota', () => {
  test('[mqtt-t169] a PUBACK or SUBACK refused for a quota (0x97) is MqttQuotaError, which keeps the connection up; other refusals stay as they were', () => {
    const js = MqttJs.create('quota').configure({ url: 'mqtt://localhost:1' }).attach();
    const inner = js as unknown as {
      _publishError(e: Error, topic: string): Error;
      _subscribeError(
        e: Error | undefined,
        grants: readonly { readonly qos: number }[] | undefined,
        params: { readonly connection: string; readonly driver: string; readonly filter: string },
      ): Error | undefined;
    };
    const busy = inner._publishError(new ErrorWithReasonCode('Quota exceeded', 0x97), 'a/b');
    assert.ok(busy instanceof MqttQuotaError);
    assert.equal(busy.params['$status'], 429);
    assert.ok(
      inner._publishError(new ErrorWithReasonCode('Not authorized', 0x87), 'a/b') instanceof
        MqttPublishRefusedError,
    );
    const params = { connection: 'quota', driver: 'js', filter: 'a/#' };
    const suback = (granted: number[]): Error =>
      new ErrorWithSubackPacket('refused', { cmd: 'suback', messageId: 1, granted });
    assert.ok(inner._subscribeError(suback([0x97]), undefined, params) instanceof MqttQuotaError);
    assert.ok(
      inner._subscribeError(suback([0x87]), undefined, params) instanceof
        MqttSubscriptionRefusedError,
    );
    assert.ok(inner._subscribeError(undefined, [{ qos: 0x97 }], params) instanceof MqttQuotaError);
  });
});

describe('the health check and refused credentials', () => {
  test('[mqtt-t170] the health check unsubscribes from a filter no subscriber has and waits for the UNSUBACK', async () => {
    const js = MqttJs.create('pinged').configure({ url: 'mqtt://localhost:1' }).attach();
    const filters: unknown[] = [];
    const inner = js as unknown as { _client: unknown };
    inner._client = {
      connected: true,
      unsubscribeAsync: (filter: unknown) => {
        filters.push(filter);
        return Promise.resolve();
      },
    };
    try {
      await js.ping();
      await js.ping();
    } finally {
      inner._client = undefined;
    }
    assert.equal(filters.length, 2);
    assert.ok(typeof filters[0] === 'string' && filters[0].startsWith('leyyo/ping/'));
    assert.equal(filters[0], filters[1]);
  });

  test('[mqtt-t171] a CONNACK that refuses the credentials or a grant is MqttAuthenticationError; other codes stay unavailable', () => {
    const js = MqttJs.create('refused').configure({ url: 'mqtt://localhost:1' }).attach();
    const map = (e: unknown): unknown =>
      (js as unknown as { mapError(e: unknown, op: string): unknown }).mapError(e, 'publish');
    for (const code of [4, 5, 0x86, 0x87, 0x8c]) {
      assert.ok(
        map(new ErrorWithReasonCode('Connection refused', code)) instanceof MqttAuthenticationError,
        String(code),
      );
    }
    assert.ok(map(new ErrorWithReasonCode('Server busy', 0x89)) instanceof MqttUnavailableError);
  });
});

describe('a message that cannot be handled', () => {
  test('[mqtt-t172] a failed hand-over is logged and leaves the packet unacknowledged; MQTT.js takes the next one, nothing is unhandled', async () => {
    const js = MqttJs.create('failing').configure({ url, protocolVersion: 4 }).attach();
    await js.connect();
    const inner = js as unknown as { receive(wire: object): Promise<void> };
    inner.receive = () => Promise.reject(new Error('the base failed'));
    const unhandled: unknown[] = [];
    const onUnhandled = (e: unknown): void => void unhandled.push(e);
    process.on('unhandledRejection', onUnhandled);
    const lines = logger.$testCapture();
    try {
      const answers: unknown[] = [];
      js.native.handleMessage(
        {
          cmd: 'publish',
          topic: 'devices/1',
          payload: Buffer.from('{}'),
          qos: 1,
          retain: false,
          dup: false,
          messageId: 7,
        },
        (e?: Error) => {
          answers.push(e);
        },
      );
      await testTool.settle(20);
      assert.equal(answers.length, 1);
      assert.ok(answers[0] instanceof Error);
      testMatch.same(unhandled, []);
      assert.equal(
        lines.some((l) => l.message === 'a message could not be handled'),
        true,
      );
    } finally {
      process.off('unhandledRejection', onUnhandled);
      await js.close();
    }
  });
});
