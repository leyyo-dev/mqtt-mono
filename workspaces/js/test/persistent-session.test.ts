import { afterEach, describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
import { config, connections, Injectable, Input, OnVerify, Output, testResets } from '@leyyo/core';
import { testMatch, testTool } from '@leyyo/core/testing';
import {
  MqttHost,
  mqtts,
  MqttSubscriber,
  mqttSubscribers,
  OnTopic,
  type MqttMessage,
} from '@leyyo/mqtt';
import { AedesProvider } from '@leyyo/mqtt-aedes';
import { MqttJs, type MqttJsOptions } from '@leyyo/mqtt-js';

// A persistent session (`clean: false`) keeps the messages published while the service is away;
// the next start receives them for every filter. Runs on an Aedes broker in the test process
// (MQTT 3.1.1) always, and on a real server on MQTT 5 when MQTT_JS_URL is set (`ly-mosquitto`, with
// MQTT_JS_USERNAME and MQTT_JS_PASSWORD).
const env = testTool.envOf('MQTT_JS');
const url = env['url'];

const got: unknown[] = [];

/** Two filters, so two subscriptions: the second subscribed only after the first returned. */
@MqttSubscriber({ mqtt: 'kept' })
export class KeptSubscriber {
  @OnTopic('alerts/fire')
  @Input('leyyo.core.Integer')
  @Output('undefined')
  fire(data: number): Promise<void> {
    got.push(['fire', data]);
    return Promise.resolve();
  }

  @OnTopic('devices/+/telemetry')
  @Input('leyyo.core.Integer')
  @Output('undefined')
  telemetry(data: number): Promise<void> {
    got.push(['telemetry', data]);
    return Promise.resolve();
  }
}

afterEach(async () => {
  got.length = 0;
  connections.$testReset();
  mqttSubscribers.$testReset();
  mqtts.$testReset();
  config.$testReset();
  await testResets.$testRun();
});

/** Forgets the connections and subscribers of the last start, as a new process would. */
async function restart(): Promise<void> {
  connections.$testReset();
  mqttSubscribers.$testReset();
  mqtts.$testReset();
  await testResets.$testRun();
}

/**
 * Starts the service on a persistent session, stops it, publishes to both filters while it is
 * away, then starts it again; resolves with the sorted messages the handlers got and the number
 * of subscriptions.
 */
async function messagesAfterRestart(server: Partial<MqttJsOptions> & { url: string }): Promise<{
  messages: unknown[];
  subscriptions: number;
}> {
  const prefix = `ps${String(process.pid)}x${String(Date.now())}`;
  const kept = {
    ...server,
    prefix,
    clientId: `${prefix}-kept`,
    clean: false,
    sessionExpirySeconds: 60,
  };
  MqttJs.create('kept').configure(kept).attach();
  const first = new MqttHost();
  await first.connect();
  await first.serve();
  await first.close();
  await restart();
  const sender = MqttJs.create('sender')
    .configure({ ...server, prefix })
    .attach();
  await sender.connect();
  await sender.publish('alerts/fire', { data: 1, qos: 1 });
  await sender.publish('devices/d-1/telemetry', { data: 2, qos: 1 });
  await sender.publish('devices/d-2/telemetry', { data: 3, qos: 1 });
  await sender.close();
  await restart();
  MqttJs.create('kept').configure(kept).attach();
  const second = new MqttHost();
  await second.connect();
  await second.serve();
  try {
    await testTool.until(() => got.length >= 3 || undefined, { timeoutMs: 3000 });
    return {
      // Two subscriptions: the order across them is the server's.
      messages: [...got].sort((a, b) => JSON.stringify(a).localeCompare(JSON.stringify(b))),
      subscriptions: mqttSubscribers.list().length,
    };
  } finally {
    await second.close();
  }
}

/** What every filter got after the restart. */
const EXPECTED = {
  messages: [
    ['fire', 1],
    ['telemetry', 2],
    ['telemetry', 3],
  ],
  subscriptions: 2,
};

describe('a persistent session on mqtt.js', () => {
  test('[mqtt-t233] on aedes, the messages queued while the service was away reach the handlers of every filter', async () => {
    // A slow SUBACK, as from a busy server: the queue of the session goes out meanwhile.
    const broker = AedesProvider.create()
      .aedes({
        authorizeSubscribe: (_client, subscription, done) => {
          setTimeout(() => {
            done(null, subscription);
          }, 100);
        },
      })
      .broker({ port: 0, host: '127.0.0.1' })
      .attach();
    const { port } = await broker.listen();
    try {
      testMatch.same(
        await messagesAfterRestart({
          url: `mqtt://127.0.0.1:${String(port)}`,
          protocolVersion: 4,
        }),
        EXPECTED,
      );
    } finally {
      await broker.close();
    }
  });

  test.skipIf(url === undefined)(
    '[mqtt-t234] on a server on MQTT 5, the messages queued while the service was away reach the handlers of every filter',
    async () => {
      testMatch.same(
        await messagesAfterRestart({
          url: url ?? '',
          username: env['username'],
          password: env['password'],
        }),
        EXPECTED,
      );
    },
  );
});

describe('a start that fails its checks', () => {
  test('[mqtt-t274] on aedes, a persistent session opens only after the checks: a failed start takes none of its queue', async () => {
    @Injectable()
    class FailingVerification {
      // A check that takes a while, as one that asks another service does.
      @OnVerify()
      async verify(): Promise<void> {
        await new Promise((resolve) => setTimeout(resolve, 200));
        throw new Error('injected verification failure');
      }
    }
    const broker = AedesProvider.create().broker({ port: 0, host: '127.0.0.1' }).attach();
    const { port } = await broker.listen();
    const server = { url: `mqtt://127.0.0.1:${String(port)}`, protocolVersion: 4 as const };
    const prefix = `pf${String(process.pid)}x${String(Date.now())}`;
    const kept = {
      ...server,
      prefix,
      clientId: `${prefix}-kept`,
      clean: false,
      sessionExpirySeconds: 60,
    };
    try {
      MqttJs.create('kept').configure(kept).attach();
      const first = new MqttHost();
      await first.connect();
      await first.serve();
      await first.close();
      await restart();
      const sender = MqttJs.create('sender')
        .configure({ ...server, prefix })
        .attach();
      await sender.connect();
      await sender.publish('alerts/fire', { data: 1, qos: 1 });
      await sender.close();
      await restart();
      // The start fails at its checks: the session is not opened, so its queue stays on the server.
      MqttJs.create('kept').configure(kept).attach();
      await assert.rejects(
        testTool.lifecycle([MqttHost, KeptSubscriber, FailingVerification]).start(),
      );
      await new Promise((resolve) => setTimeout(resolve, 300));
      testMatch.same(got, []);
      await mqtts.get('kept').close();
      await restart();
      // The next start that passes takes it.
      MqttJs.create('kept').configure(kept).attach();
      const next = new MqttHost();
      await next.connect();
      await next.serve();
      try {
        await testTool.until(() => got.length >= 1 || undefined, { timeoutMs: 3000 });
        testMatch.same(got, [['fire', 1]]);
      } finally {
        await next.close();
      }
    } finally {
      await broker.close();
    }
  });
});

describe('subscription identifiers on a persistent session', () => {
  test.skipIf(url === undefined)(
    '[mqtt-t242] on a server on MQTT 5, a deploy that reorders the subscribers and adds one still handles the queued messages',
    async () => {
      const prefix = `si${String(process.pid)}x${String(Date.now())}`;
      const server = { url: url ?? '', username: env['username'], password: env['password'] };
      const kept = {
        ...server,
        prefix,
        clientId: `${prefix}-kept`,
        clean: false,
        sessionExpirySeconds: 60,
      };
      /** Registers the filters in order before the connection opens, as the host does. */
      const start = async (filters: readonly string[]): Promise<void> => {
        const mqtt = MqttJs.create('kept').configure(kept).attach();
        const registrations = filters.map((filter) =>
          mqtt.$leyyo.register({
            filters: [filter],
            handler: (message: MqttMessage) => {
              got.push([filter, message.data]);
              return Promise.resolve();
            },
          }),
        );
        await mqtt.connect();
        for (const registration of registrations) {
          await registration.subscribe();
        }
      };
      await start(['alerts/fire', 'devices/+/telemetry']);
      await mqtts.get('kept').close();
      await restart();
      const sender = MqttJs.create('sender')
        .configure({ ...server, prefix })
        .attach();
      await sender.connect();
      await sender.publish('alerts/fire', { data: 1, qos: 1 });
      await sender.publish('devices/d-1/telemetry', { data: 2, qos: 1 });
      await sender.close();
      await restart();
      // The next deploy: a new subscriber first, the others in the other order.
      await start(['logs/#', 'devices/+/telemetry', 'alerts/fire']);
      try {
        await testTool.until(() => got.length >= 2 || undefined, { timeoutMs: 3000 });
        testMatch.same(
          [...got].sort((a, b) => JSON.stringify(a).localeCompare(JSON.stringify(b))),
          [
            ['alerts/fire', 1],
            ['devices/+/telemetry', 2],
          ],
        );
      } finally {
        await mqtts.get('kept').close();
      }
    },
  );
});

describe('held-back listeners', () => {
  test('[mqtt-t241] a persistent session with held-back listeners stops the start, naming the fix', async () => {
    MqttJs.create('kept')
      .configure({ url: 'mqtt://127.0.0.1:1', clean: false, listeners: false })
      .attach();
    const host = new MqttHost();
    await assert.rejects(
      host.connect(),
      testMatch.error({ code: 'leyyo.mqtt.persistent-held-back' }),
    );
    // A clean session holds them back as before.
    await restart();
    MqttJs.create('kept').configure({ url: 'mqtt://127.0.0.1:1', listeners: false }).attach();
    const clean = new MqttHost();
    await clean.connect();
    testMatch.same(mqttSubscribers.held('kept'), ['KeptSubscriber']);
    await clean.close();
  });
});
