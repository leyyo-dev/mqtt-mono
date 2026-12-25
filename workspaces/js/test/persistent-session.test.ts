import { afterEach, describe, test, vi } from 'vitest';
import { strict as assert } from 'node:assert';
import {
  config,
  connections,
  Injectable,
  Input,
  OnVerify,
  Output,
  provider,
  testResets,
} from '@leyyo/core';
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

/**
 * Two members of a shared group on persistent sessions; the subscriber of one is gone after a
 * deploy. Resolves with the messages the other got and the warnings of the first.
 */
async function lostByGoneMember(
  server: Partial<MqttJsOptions> & { url: string },
  isRetired: boolean,
): Promise<{ handled: number; warnings: number }> {
  const prefix = `rf${String(process.pid)}x${String(Date.now())}${isRetired ? 'r' : ''}`;
  const connection = (name: string, options: Partial<MqttJsOptions> = {}): MqttJs =>
    MqttJs.create(`${name}${isRetired ? '-r' : ''}`)
      .configure({
        ...server,
        prefix,
        clientId: `${prefix}-${name}`,
        clean: false,
        sessionExpirySeconds: 60,
        ...options,
      })
      .attach();
  const share = { filters: 'jobs/+', group: 'workers' };
  const before = connection('member');
  await before.connect();
  await before.subscribe({ ...share, handler: () => Promise.resolve() });
  await before.close();
  const warn = vi.spyOn(console, 'warn').mockImplementation(() => undefined);
  const after = connection('after', {
    clientId: `${prefix}-member`,
    ...(isRetired ? { retiredFilters: [`$share/workers/${prefix}/jobs/+`] } : {}),
  });
  const stays = connection('stays');
  let handled = 0;
  try {
    await stays.connect();
    await stays.subscribe({
      ...share,
      handler: () => {
        handled++;
        return Promise.resolve();
      },
    });
    await after.connect();
    await testTool.settle(100);
    for (let index = 0; index < 20; index++) {
      await stays.publish(`jobs/${String(index)}`, { data: index, qos: 1 });
    }
    await testTool.settle(200);
    return {
      handled,
      warnings: warn.mock.calls.filter((c) => String(c[0]).includes('came for no subscriber'))
        .length,
    };
  } finally {
    warn.mockRestore();
    await after.close();
    await stays.close();
  }
}

describe('a filter an earlier deploy subscribed', () => {
  test('[mqtt-t390] on aedes, a persistent session that still has it warns of the messages it loses; retiredFilters unsubscribes it', async () => {
    const broker = AedesProvider.create().broker({ port: 0, host: '127.0.0.1' }).attach();
    const { port } = await broker.listen();
    const server = { url: `mqtt://127.0.0.1:${String(port)}`, protocolVersion: 4 } as const;
    const base = { ...server, clientId: 'old', clean: false, prefix: 'old' } as const;
    try {
      // Aedes has no shared groups: the messages of a plain filter.
      const before = MqttJs.create('before').configure(base).attach();
      await before.connect();
      await before.subscribe({ filters: 'jobs/+', handler: () => Promise.resolve() });
      await before.close();
      const sender = MqttJs.create('sender').configure(server).attach();
      await sender.connect();
      const lost = async (name: string, retiredFilters: string[]): Promise<number> => {
        const warn = vi.spyOn(console, 'warn').mockImplementation(() => undefined);
        const mqtt = MqttJs.create(name)
          .configure({ ...base, retiredFilters })
          .attach();
        await mqtt.connect();
        await testTool.settle(50);
        await sender.publish('old/jobs/1', { data: 1, qos: 1 });
        await sender.publish('old/jobs/2', { data: 2, qos: 1 });
        await testTool.settle(50);
        await mqtt.close();
        const lines = warn.mock.calls.filter((c) => String(c[0]).includes('for no subscriber'));
        warn.mockRestore();
        return lines.length;
      };
      // One warning for both messages.
      assert.equal(await lost('without', []), 1);
      assert.equal(await lost('retired', ['old/jobs/+']), 0);
      await sender.close();
    } finally {
      await broker.close();
      provider.$testReset();
    }
  });

  test.skipIf(url === undefined)(
    '[mqtt-t391] on a server on MQTT 5, a gone member of a shared group loses its share with a warning; with retiredFilters the other members get every message',
    async () => {
      const server = { url: url ?? '', username: env['username'], password: env['password'] };
      const gone = await lostByGoneMember(server, false);
      assert.ok(gone.handled < 20, String(gone.handled));
      assert.equal(gone.warnings, 1);
      testMatch.same(await lostByGoneMember(server, true), { handled: 20, warnings: 0 });
    },
  );
});
