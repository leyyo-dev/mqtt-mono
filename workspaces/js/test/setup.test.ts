import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from 'vitest';
import {
  config,
  ConfigLoadError,
  DeveloperError,
  envSource,
  sourceHookTool,
  stereotypes,
  type SourceOpened,
} from '@leyyo/core';
import { MqttSubscriptionRefusedError, MqttUnavailableError, mqtts } from '@leyyo/mqtt';
import { AedesProvider } from '@leyyo/mqtt-aedes';
import { MQTT_JS_CONFIG, MqttJs, MqttJsConfig } from '@leyyo/mqtt-js';

/** The key of a developer error, or `undefined` for anything else. */
function codeOf(call: () => unknown): string | undefined {
  try {
    call();
  } catch (e) {
    return e instanceof DeveloperError ? e.code : undefined;
  }
  return undefined;
}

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
  vi.unstubAllEnvs();
});

describe('[4.1] setup', () => {
  it('[4.1.1] the client does not exist before connecting', () => {
    const mqtt = MqttJs.create('early').configure({ url: 'mqtt://127.0.0.1:1' }).attach();
    expect(mqtt.isConnected).toBe(false);
    expect(mqtt.hasProperties).toBe(true);
    expect(codeOf(() => mqtt.native)).toBe('leyyo.mqtt.not-open');
  });

  it('[4.1.2] connecting without MQTT_JS_URL in the config fails on the config', async () => {
    config.load({ sources: [{ name: 'test', keys: () => [], get: () => undefined }] });
    await expect(MqttJs.create().configure(MQTT_JS_CONFIG).attach().connect()).rejects.toThrow(
      ConfigLoadError,
    );
  });

  it('[4.1.3] reads MQTT_JS_URL, and fails when the first attempt fails', async () => {
    const values: Readonly<Record<string, string>> = {
      MQTT_JS_URL: 'mqtt://127.0.0.1:1',
      MQTT_JS_PROTOCOL_VERSION: '4',
      MQTT_JS_RECONNECT_PERIOD_MS: '0',
    };
    config.load({
      sources: [{ name: 'test', keys: () => Object.keys(values), get: (k) => values[k] }],
    });
    await expect(MqttJs.create().configure(MQTT_JS_CONFIG).attach().connect()).rejects.toThrow(
      MqttUnavailableError,
    );
  });

  it('[4.1.4] closing a connection that never opened does nothing', async () => {
    const mqtt = MqttJs.create('idle').configure({ url: 'mqtt://127.0.0.1:1' }).attach();
    await expect(mqtt.close()).resolves.toBeUndefined();
  });

  it('[4.1.5] an attached MQTT.js connection is an `mqtt:js`', () => {
    const mqtt = MqttJs.create('typed').configure({ url: 'mqtt://127.0.0.1:1' }).attach();
    expect(stereotypes.of(mqtt)?.kind).toBe('mqtt');
    expect(stereotypes.of(mqtt)?.sub).toBe('js');
  });
});

describe('[4.2] the server', () => {
  it('[4.2.1] a refused subscription is a MqttSubscriptionRefusedError', async () => {
    const mqtt = MqttJs.create('refusing').configure({ url, protocolVersion: 4 }).attach();
    await mqtt.connect();
    await expect(
      mqtt.subscribe({ filters: 'secret/keys', handler: () => Promise.resolve() }),
    ).rejects.toThrow(MqttSubscriptionRefusedError);
    await mqtt.close();
  });

  it('[4.2.2] a message is acknowledged once its handler ran', async () => {
    const mqtt = MqttJs.create('acking').configure({ url, protocolVersion: 4 }).attach();
    await mqtt.connect();
    const events: string[] = [];
    broker.native.on('ack', () => events.push('ack'));
    await mqtt.subscribe({
      filters: 'orders/order-created',
      handler: async () => {
        await new Promise((resolve) => setTimeout(resolve, 30));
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
    const end = Date.now() + 2000;
    while (events.length < 2 && Date.now() < end) {
      await new Promise((resolve) => setTimeout(resolve, 10));
    }
    expect(events).toEqual(['handled', 'ack']);
    await mqtt.close();
  });
});

describe('[4.3] config', () => {
  it('[4.3.1] the main connection reads MQTT_JS_*, another name MQTT_JS_<NAME>_*', () => {
    vi.stubEnv('MQTT_JS_URL', 'mqtt://main:1883');
    vi.stubEnv('MQTT_JS_USERNAME', 'yelmer');
    vi.stubEnv('MQTT_JS_PASSWORD', 'secret');
    vi.stubEnv('MQTT_JS_PROTOCOL_VERSION', '4');
    vi.stubEnv('MQTT_JS_DEVICES_URL', 'mqtts://devices:8883');
    vi.stubEnv('MQTT_JS_DEVICES_CLIENT_ID', 'gateway');
    vi.stubEnv('MQTT_JS_DEVICES_PREFIX', 'prod');
    const main = MqttJs.create().configure(MQTT_JS_CONFIG).attach();
    const devices = MqttJs.create('devices').configure(MQTT_JS_CONFIG).attach();
    config.load({ sources: [envSource()] });
    expect(main.$leyyo.options()).toMatchObject({
      url: 'mqtt://main:1883',
      username: 'yelmer',
      password: 'secret',
      protocolVersion: 4,
    });
    expect(main.hasProperties).toBe(false);
    expect(devices.$leyyo.options()).toMatchObject({
      url: 'mqtts://devices:8883',
      clientId: 'gateway',
      prefix: 'prod',
    });
    expect(devices.$leyyo.options().username).toBeUndefined();
  });

  it('[4.3.2] MQTTJS_SOCKS_PROXY, the variable of MQTT.js, is the alias of MQTT_JS_SOCKS_PROXY', () => {
    vi.stubEnv('MQTT_JS_URL', 'mqtt://main:1883');
    vi.stubEnv('MQTTJS_SOCKS_PROXY', 'socks5://proxy:1080');
    const main = MqttJs.create().configure(MQTT_JS_CONFIG).attach();
    config.load({ sources: [envSource()] });
    expect(main.$leyyo.options().socksProxy).toBe('socks5://proxy:1080');
  });

  it('[4.3.3] the token, the config class and an arrow returning it read the same section', () => {
    vi.stubEnv('MQTT_JS_URL', 'mqtt://main:1883');
    vi.stubEnv('MQTT_JS_A_URL', 'mqtt://a:1883');
    vi.stubEnv('MQTT_JS_B_URL', 'mqtt://b:1883');
    const main = MqttJs.create().configure(MqttJsConfig).attach();
    const a = MqttJs.create('a')
      .configure(() => MqttJsConfig)
      .attach();
    const b = MqttJs.create('b').configure(MQTT_JS_CONFIG).attach();
    config.load({ sources: [envSource()] });
    expect([main, a, b].map((m) => m.$leyyo.options().url)).toEqual([
      'mqtt://main:1883',
      'mqtt://a:1883',
      'mqtt://b:1883',
    ]);
  });

  it('[4.3.4] a topic prefix of the config that is not kebab-case is a developer error', () => {
    vi.stubEnv('MQTT_JS_URL', 'mqtt://main:1883');
    vi.stubEnv('MQTT_JS_PREFIX', 'a/b');
    const main = MqttJs.create().configure(MQTT_JS_CONFIG).attach();
    config.load({ sources: [envSource()] });
    expect(codeOf(() => main.$leyyo.options())).toBe('leyyo.mqtt.invalid-prefix');
  });
});

describe('[4.4] setup methods', () => {
  it('[4.4.1] .configure(...) is required and called once', () => {
    expect(codeOf(() => MqttJs.create('bare').attach())).toBe('leyyo.mqtt.missing-options');
    const setup = MqttJs.create('twice').configure({ url });
    expect(codeOf(() => setup.configure(MQTT_JS_CONFIG))).toBe('leyyo.mqtt.repeated-option');
  });

  it('[4.4.2] .native(...) is optional and called once', () => {
    const setup = MqttJs.create('lib').native({ keepalive: 5 });
    expect(codeOf(() => setup.native({ keepalive: 10 }))).toBe('leyyo.mqtt.repeated-option');
    expect(setup.configure({ url }).attach().$leyyo.library).toEqual({ keepalive: 5 });
  });

  it('[4.4.3] the options win over .native(...), the URL over its host and port', async () => {
    const mqtt = MqttJs.create('merged')
      .configure({ url, protocolVersion: 4, clientId: 'own' })
      .native({ clientId: 'lib', host: 'elsewhere', port: 1, keepalive: 5 })
      .attach();
    await mqtt.connect();
    expect(mqtt.native.options).toMatchObject({
      clientId: 'own',
      hostname: '127.0.0.1',
      keepalive: 5,
      protocolVersion: 4,
    });
    await mqtt.close();
  });

  it('[4.4.4] a protocol version other than 3, 4 or 5 is a developer error', async () => {
    const mqtt = MqttJs.create('v6')
      .configure({ url, protocolVersion: 6 as 5 })
      .attach();
    await expect(mqtt.connect()).rejects.toThrow(
      expect.objectContaining({ code: 'leyyo.mqtt.js.invalid-protocol-version' }),
    );
  });
});

describe('[4.5] hooks', () => {
  it('[4.5.1] a @Secret field given in options goes out as a digest, never in clear', async () => {
    const key = { id: 'k1', secret: 'hook-key' };
    const opened: SourceOpened[] = [];
    mqtts.hook({ opened: (e) => void opened.push(e) }, { digestKey: key });
    const mqtt = MqttJs.create('hooked')
      .configure({ url, protocolVersion: 4, username: 'ada', password: 'Fener77!!' })
      .attach();
    await mqtt.connect();
    await mqtt.close();
    await new Promise((resolve) => setTimeout(resolve, 0));
    expect(opened[0]).toMatchObject({
      area: 'mqtt',
      tech: 'js',
      name: 'hooked',
      given: 'options',
      fields: { url, username: 'ada' },
    });
    expect(opened[0]?.fields['password']).toEqual(sourceHookTool.digest('Fener77!!', key));
    expect(JSON.stringify(opened)).not.toContain('Fener77');
  });
});
