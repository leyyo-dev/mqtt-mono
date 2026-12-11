import { afterEach, describe, onTestFinished, test, vi } from 'vitest';
import { strict as assert } from 'node:assert';
import { asl, config, defineAslRules, logger, messaging } from '@leyyo/core';
import { testMatch, testTool } from '@leyyo/core/testing';
import { MqttHost, MqttUnavailableError, mqtts, type MqttWireIncoming } from '@leyyo/mqtt';
import { MqttMemory } from '@leyyo/mqtt/testing';

afterEach(() => {
  mqtts.$testReset();
  logger.$testReset();
});

/** A connected memory MQTT connection. */
async function open(prefix?: string, isBaggageTrusted?: boolean): Promise<MqttMemory> {
  const setup = MqttMemory.create();
  const mqtt = setup
    .configure({
      ...(prefix === undefined ? {} : { prefix }),
      ...(isBaggageTrusted === undefined ? {} : { isBaggageTrusted }),
    })
    .attach();
  await mqtt.connect();
  return mqtt;
}

/** Hands the connection a message as a device would send it, past the publisher's checks. */
function receive(mqtt: MqttMemory, wire: MqttWireIncoming): Promise<void> {
  return (mqtt as unknown as { receive(w: MqttWireIncoming): Promise<void> }).receive(wire);
}

describe('prefix', () => {
  test('[mqtt-t106] the prefix is on the wire, never in the received topic', async () => {
    const mqtt = await open('dev');
    const got: string[] = [];
    await mqtt.subscribe({
      filters: 'orders/+',
      handler: (m) => {
        got.push(m.topic);
        return Promise.resolve();
      },
    });
    await mqtt.publish('orders/order-created', { data: 1 });
    await mqtt.drain();
    testMatch.same([...mqtt.native.published.keys()], ['dev/orders/order-created']);
    testMatch.same(got, ['orders/order-created']);
  });
});

describe('delivery', () => {
  test('[mqtt-t107] a message matched by two filters of one subscription comes once', async () => {
    const mqtt = await open();
    let count = 0;
    await mqtt.subscribe({
      filters: ['orders/order-created', 'orders/#'],
      handler: () => {
        count++;
        return Promise.resolve();
      },
    });
    await mqtt.publish('orders/order-created', { data: 1 });
    await mqtt.drain();
    assert.equal(count, 1);
  });

  test('[mqtt-t108] a failing handler and an unreadable payload are logged', async () => {
    const mqtt = await open();
    const lines = logger.$testCapture();
    await mqtt.subscribe({
      filters: 'orders/order-created',
      handler: () => Promise.reject(new Error('broken')),
    });
    await mqtt.publish('orders/order-created', { data: 1 });
    await mqtt.publish('orders/order-created', { data: 'not json', format: 'text' });
    await mqtt.drain();
    testMatch.same(
      lines.map((l) => l.message),
      ['an MQTT message could not be handled', 'an MQTT payload could not be read'],
    );
  });

  test('[mqtt-t109] close waits for the messages already received', async () => {
    const mqtt = await open();
    const done: number[] = [];
    await mqtt.subscribe<number>({
      filters: 'orders/order-created',
      handler: async (m) => {
        await testTool.settle(20);
        done.push(m.data);
      },
    });
    await mqtt.publish('orders/order-created', { data: 1 });
    await mqtt.close();
    testMatch.same(done, [1]);
  });

  test('[mqtt-t110] a shared subscription has its group on the wire and in messaging', async () => {
    const mqtt = await open('dev');
    const groups: (string | undefined)[] = [];
    const sub = await mqtt.subscribe({
      filters: 'devices/+/telemetry',
      group: 'telemetry-writer',
      handler: () => {
        groups.push(messaging.group);
        return Promise.resolve();
      },
    });
    await mqtt.publish('devices/d1/telemetry', { data: 1 });
    await mqtt.drain();
    assert.equal(sub.group, 'telemetry-writer');
    testMatch.same(groups, ['telemetry-writer']);
    await assert.rejects(
      mqtt.subscribe({ filters: 'x/y', group: 'Bad Group', handler: () => Promise.resolve() }),
      testMatch.error({ code: 'leyyo.mqtt.invalid-group' }),
    );
  });
  test('[mqtt-t111] on MQTT 5 a message goes only to the subscriptions it names', async () => {
    const mqtt = await open();
    const old: string[] = [];
    const late: string[] = [];
    await mqtt.subscribe<string>({
      filters: 'settings/+',
      format: 'text',
      handler: (m) => {
        old.push(m.data);
        return Promise.resolve();
      },
    });
    await mqtt.publish('settings/level', { data: 'debug', format: 'text', retain: true });
    await mqtt.subscribe<string>({
      filters: 'settings/#',
      format: 'text',
      handler: (m) => {
        late.push(m.data);
        return Promise.resolve();
      },
    });
    await mqtt.drain();
    // The retained copy goes to the new subscription only, not again to the first one.
    testMatch.same(old, ['debug']);
    testMatch.same(late, ['debug']);
  });
});

describe('wire payloads', () => {
  test('[mqtt-t197] a received payload as a plain Uint8Array, not a Buffer, is read in every format', async () => {
    const mqtt = await open();
    const got: unknown[] = [];
    for (const format of ['json', 'text', 'binary'] as const) {
      await mqtt.subscribe({
        filters: `devices/${format}`,
        format,
        handler: (m) => {
          got.push(m.data);
          return Promise.resolve();
        },
      });
    }
    const wire = (name: string, payload: Uint8Array): MqttWireIncoming => ({
      topic: `devices/${name}`,
      payload,
      qos: 1,
      isRetained: false,
      isDuplicate: false,
      headers: {},
    });
    const encoder = new TextEncoder();
    const plain = [
      encoder.encode('{"id":1}'),
      encoder.encode('started'),
      new Uint8Array([1, 2, 255]),
    ];
    assert.equal(
      plain.some((p) => Buffer.isBuffer(p)),
      false,
    );
    await receive(mqtt, wire('json', plain[0] ?? new Uint8Array()));
    await receive(mqtt, wire('text', plain[1] ?? new Uint8Array()));
    await receive(mqtt, wire('binary', plain[2] ?? new Uint8Array()));
    await mqtt.drain();
    testMatch.same(got.slice(0, 2), [{ id: 1 }, 'started']);
    const bytes = got[2];
    assert.ok(bytes instanceof Uint8Array);
    testMatch.same([...bytes], [1, 2, 255]);
  });

  test('[mqtt-t198] a published plain Uint8Array goes to the driver as the same bytes', async () => {
    const mqtt = await open();
    await mqtt.publish('images/frame', { data: new Uint8Array([1, 2, 255]), format: 'binary' });
    const [sent] = mqtt.native.published.get('images/frame') ?? [];
    assert.ok(sent?.payload instanceof Uint8Array);
    testMatch.same([...sent.payload], [1, 2, 255]);
  });
});

describe('publishing', () => {
  test('[mqtt-t112] writes the content type, QoS, retain flag and headers', async () => {
    const mqtt = await open();
    await mqtt.publish('orders/order-created', { data: { id: 1 }, qos: 2, retain: true });
    const [sent] = mqtt.native.published.get('orders/order-created') ?? [];
    testMatch.like(sent, { qos: 2, retain: true, contentType: 'application/json' });
    assert.equal(sent?.headers['data-version'], '1');
    assert.equal(mqtt.native.retained.has('orders/order-created'), true);
  });

  test('[mqtt-t113] refuses a data version that is not a positive integer', async () => {
    const mqtt = await open();
    await assert.rejects(
      mqtt.publish('orders/order-created', { data: 1, dataVersion: 0 }),
      testMatch.error({ code: 'leyyo.mqtt.invalid-data-version' }),
    );
  });
});

describe('propagation', () => {
  test('[mqtt-t114] with isBaggageTrusted the propagated context fields reach the subscriber, in the baggage property', async () => {
    const tenant = defineAslRules<{ tenantId: string }>('test.mqtt.Tenant', {
      tenantId: { type: 'leyyo.core.PlainText', propagate: true, maxLength: 64 },
    });
    const mqtt = await open(undefined, true);
    const seen: (string | undefined)[] = [];
    await mqtt.subscribe({
      filters: 'tenants/tenant-seen',
      handler: () => {
        seen.push(tenant.tenantId);
        return Promise.resolve();
      },
    });
    await asl.run('test', async () => {
      tenant.set('tenantId', 't-9');
      await mqtt.publish('tenants/tenant-seen', { data: 1 });
    });
    await mqtt.drain();
    testMatch.same(seen, ['t-9']);
    const [sent] = mqtt.native.published.get('tenants/tenant-seen') ?? [];
    assert.equal(sent?.headers['baggage'], 'test.mqtt.Tenant.tenantId=%22t-9%22');
  });

  test('[mqtt-t115] the baggage of a received message is ignored by default', async () => {
    const tenant = defineAslRules<{ tenantId: string }>('test.mqtt.Device', {
      tenantId: { type: 'leyyo.core.PlainText', propagate: true, maxLength: 64 },
    });
    const mqtt = await open();
    const seen: (string | undefined)[] = [];
    await mqtt.subscribe({
      filters: 'tenants/tenant-seen',
      handler: () => {
        seen.push(tenant.tenantId);
        return Promise.resolve();
      },
    });
    await receive(mqtt, {
      topic: 'tenants/tenant-seen',
      payload: Buffer.from('1'),
      qos: 1,
      isRetained: false,
      isDuplicate: false,
      headers: { baggage: 'test.mqtt.Device.tenantId=%22forged%22' },
    });
    testMatch.same(seen, [undefined]);
  });

  test('[mqtt-t116] a malformed correlation id of a device is not taken, a well-formed one is', async () => {
    const mqtt = await open();
    const seen: (string | undefined)[] = [];
    await mqtt.subscribe({
      filters: 'devices/+/telemetry',
      handler: () => {
        seen.push(asl.correlationId);
        return Promise.resolve();
      },
    });
    const wire = (correlationId: string): MqttWireIncoming => ({
      topic: 'devices/d1/telemetry',
      payload: Buffer.from('1'),
      qos: 1,
      isRetained: false,
      isDuplicate: false,
      headers: { 'correlation-id': correlationId },
    });
    await receive(mqtt, wire('bad id\nwith a line break'));
    await receive(mqtt, wire('corr-42'));
    assert.notEqual(seen[0], 'bad id\nwith a line break');
    assert.equal(seen[1], 'corr-42');
  });

  test('[mqtt-t117] without isBaggageTrusted, PROPAGATION_TRUSTED_KINDS decides for the mqtt kind; event does not count', async () => {
    const tenant = defineAslRules<{ tenantId: string }>('test.mqtt.Kind', {
      tenantId: { type: 'leyyo.core.PlainText', propagate: true, maxLength: 64 },
    });
    const mqtt = await open();
    const seen: (string | undefined)[] = [];
    await mqtt.subscribe({
      filters: 'tenants/tenant-seen',
      handler: () => {
        seen.push(tenant.tenantId);
        return Promise.resolve();
      },
    });
    const deliver = (): Promise<void> =>
      receive(mqtt, {
        topic: 'tenants/tenant-seen',
        payload: Buffer.from('1'),
        qos: 1,
        isRetained: false,
        isDuplicate: false,
        headers: { baggage: 'test.mqtt.Kind.tenantId=%22t-k%22' },
      });
    try {
      config.load({ sources: [testTool.source({ PROPAGATION_TRUSTED_KINDS: 'event' }, 'env')] });
      await deliver();
      config.$testReset();
      config.load({ sources: [testTool.source({ PROPAGATION_TRUSTED_KINDS: 'mqtt' }, 'env')] });
      await deliver();
    } finally {
      config.$testReset();
    }
    testMatch.same(seen, [undefined, 't-k']);
  });
});

describe('retained messages', () => {
  test('[mqtt-t118] an empty retained message clears it, reaches the subscribers and is skipped', async () => {
    const mqtt = await open();
    const lines = logger.$testCapture();
    const got: unknown[] = [];
    await mqtt.publish('settings/level', { data: { level: 'debug' }, retain: true });
    await mqtt.subscribe({
      filters: 'settings/level',
      handler: (m) => {
        got.push(m.data);
        return Promise.resolve();
      },
    });
    await mqtt.drain();
    const received = vi.spyOn(
      mqtt as unknown as { receive(w: MqttWireIncoming): Promise<void> },
      'receive',
    );
    await mqtt.clearRetained('settings/level');
    await mqtt.drain();
    // As on a server, the empty message goes to the current subscribers.
    testMatch.same(
      received.mock.calls.map(([w]) => w.payload.length),
      [0],
    );
    testMatch.same(got, [{ level: 'debug' }]);
    assert.equal(mqtt.native.retained.has('settings/level'), false);
    testMatch.same(
      lines.filter((l) => l.level === 'error'),
      [],
    );
  });

  test('[mqtt-t119] an empty payload never reaches a json handler and logs no error', async () => {
    const mqtt = await open();
    const lines = logger.$testCapture();
    let calls = 0;
    await mqtt.subscribe({
      filters: 'settings/level',
      handler: () => {
        calls += 1;
        return Promise.resolve();
      },
    });
    await receive(mqtt, {
      topic: 'settings/level',
      payload: Buffer.alloc(0),
      qos: 1,
      isRetained: true,
      isDuplicate: false,
      headers: {},
    });
    assert.equal(calls, 0);
    testMatch.same(
      lines.filter((l) => l.level === 'error'),
      [],
    );
  });
});

describe('handler timeout', () => {
  test('[mqtt-t120] a hung handler is settled after handlerTimeoutMs, its signal aborted, and the next message runs', async () => {
    const mqtt = await open();
    const lines = logger.$testCapture();
    const signals: AbortSignal[] = [];
    const got: number[] = [];
    await mqtt.subscribe<number>({
      filters: 'orders/order-created',
      handlerTimeoutMs: 30,
      handler: (m, signal) => {
        signals.push(signal);
        got.push(m.data);
        // The first message never ends.
        return m.data === 1 ? new Promise(() => undefined) : Promise.resolve();
      },
    });
    await mqtt.publish('orders/order-created', { data: 1 });
    await mqtt.publish('orders/order-created', { data: 2 });
    await mqtt.drain();
    testMatch.same(got, [1, 2]);
    assert.equal(signals[0]?.aborted, true);
    testMatch.like(signals[0].reason, { name: 'HandlerTimeoutError' });
    assert.equal(signals[1]?.aborted, false);
    // The handler never ends: past its grace (1 s at least) it is logged and left behind.
    testMatch.same(
      lines.map((l) => l.message),
      [
        'a timed-out MQTT handler did not end within its grace; the subscriber takes the next message while it runs',
        'an MQTT message could not be handled',
      ],
    );
  });

  test('[mqtt-t121] the connection gives the default, the subscriber its own; invalid values are refused', async () => {
    const setup = MqttMemory.create();
    const mqtt = setup.configure({ handlerTimeoutMs: 20 }).attach();
    await mqtt.connect();
    const lines = logger.$testCapture();
    await mqtt.subscribe({ filters: 'a/b', handler: () => new Promise(() => undefined) });
    await mqtt.publish('a/b', { data: 1 });
    await mqtt.drain();
    // The handler never ends: past its grace (1 s at least) it is logged and left behind.
    testMatch.same(
      lines.map((l) => l.message),
      [
        'a timed-out MQTT handler did not end within its grace; the subscriber takes the next message while it runs',
        'an MQTT message could not be handled',
      ],
    );
    await assert.rejects(
      mqtt.subscribe({ filters: 'c/d', handlerTimeoutMs: 0, handler: () => Promise.resolve() }),
      testMatch.error({ code: 'leyyo.mqtt.invalid-handler-timeout' }),
    );
    assert.equal(
      testTool.codeOf(() =>
        MqttMemory.named('other').configure({ handlerTimeoutMs: 1.5 }).attach(),
      ),
      'leyyo.mqtt.invalid-handler-timeout',
    );
  });
});

describe('data version of a received message', () => {
  test('[mqtt-t122] a data-version that is not a positive integer is dropped before the handler', async () => {
    const mqtt = await open();
    const lines = logger.$testCapture();
    const versions: number[] = [];
    await mqtt.subscribe({
      filters: 'devices/+/telemetry',
      handler: (m) => {
        versions.push(m.dataVersion);
        return Promise.resolve();
      },
    });
    for (const version of ['0', '-1', '1.5', 'abc', '', '01', '99999999999999999999', '2']) {
      await receive(mqtt, {
        topic: 'devices/d1/telemetry',
        payload: Buffer.from('1'),
        qos: 1,
        isRetained: false,
        isDuplicate: false,
        headers: { 'data-version': version },
      });
    }
    await receive(mqtt, {
      topic: 'devices/d1/telemetry',
      payload: Buffer.from('1'),
      qos: 1,
      isRetained: false,
      isDuplicate: false,
      headers: {},
    });
    testMatch.same(versions, [2, 1]);
    assert.equal(
      lines.filter((l) => l.message === 'an MQTT message with an invalid data-version is dropped')
        .length,
      7,
    );
  });
});

describe('context of a handler', () => {
  test('[mqtt-t123] a handler runs in an mqtt context, with the messaging and mqttCall fields', async () => {
    const mqtt = await open();
    const seen: { kind: string | undefined; system: string | undefined }[] = [];
    await mqtt.subscribe({
      filters: 'devices/+/telemetry',
      handler: () => {
        seen.push({ kind: asl.kind, system: messaging.system });
        return Promise.resolve();
      },
    });
    await mqtt.publish('devices/d1/telemetry', { data: 1 });
    await mqtt.drain();
    testMatch.same(seen, [{ kind: 'mqtt', system: 'mqtt' }]);
  });
});

describe('grace and backlog of a subscriber', () => {
  test('[mqtt-t124] a timed-out handler that honours its signal ends within the grace before the next message', async () => {
    const mqtt = MqttMemory.create().configure({ handlerGraceMs: 200 }).attach();
    await mqtt.connect();
    const lines = logger.$testCapture();
    const events: string[] = [];
    await mqtt.subscribe<number>({
      filters: 'orders/order-created',
      handlerTimeoutMs: 20,
      handler: (m, signal) => {
        events.push(`start ${String(m.data)}`);
        if (m.data !== 1) {
          return Promise.resolve();
        }
        return new Promise((resolve) => {
          signal.addEventListener('abort', () => {
            setTimeout(() => {
              events.push('end 1');
              resolve();
            }, 10);
          });
        });
      },
    });
    await mqtt.publish('orders/order-created', { data: 1 });
    await mqtt.publish('orders/order-created', { data: 2 });
    await mqtt.drain();
    testMatch.same(events, ['start 1', 'end 1', 'start 2']);
    testMatch.same(
      lines.map((l) => l.message),
      ['an MQTT message could not be handled'],
    );
  });

  test('[mqtt-t125] a subscriber holding maxPending messages drops the next ones, with one warning', async () => {
    const mqtt = MqttMemory.create().configure({ maxPending: 2 }).attach();
    await mqtt.connect();
    const lines = logger.$testCapture();
    let release: () => void = () => undefined;
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    const got: number[] = [];
    await mqtt.subscribe<number>({
      filters: 'devices/+/telemetry',
      handler: async (m) => {
        await gate;
        got.push(m.data);
      },
    });
    const received: Promise<void>[] = [];
    for (let index = 1; index <= 5; index++) {
      received.push(
        receive(mqtt, {
          topic: 'devices/d1/telemetry',
          payload: Buffer.from(String(index)),
          qos: 0,
          isRetained: false,
          isDuplicate: false,
          headers: {},
        }),
      );
    }
    release();
    // Every message is settled (acknowledged), the dropped ones at once.
    await Promise.all(received);
    await mqtt.drain();
    testMatch.same(got, [1, 2]);
    testMatch.same(
      lines.filter((l) => l.level === 'warn').map((l) => l.message),
      ['an MQTT subscriber holds too many messages; the next ones are dropped'],
    );
  });
});

describe('stopping a subscriber', () => {
  const wireOf = (data: number): MqttWireIncoming => ({
    topic: 'orders/order-created',
    payload: Buffer.from(String(data)),
    qos: 1,
    isRetained: false,
    isDuplicate: false,
    headers: {},
  });

  test('[mqtt-t126] a handler stops its own subscriber at once; the messages received before are still handled', async () => {
    const mqtt = await open();
    const lines = logger.$testCapture();
    const events: string[] = [];
    const sub = await mqtt.subscribe<number>({
      filters: 'orders/order-created',
      handlerTimeoutMs: 500,
      handler: async (m, signal) => {
        if (m.data === 1) {
          await sub.stop();
          events.push(`stopped ${String(signal.aborted)}`);
          return;
        }
        events.push(`handled ${String(m.data)}`);
      },
    });
    const started = performance.now();
    // Both are acknowledged once handled, without waiting for the handler's time limit.
    await Promise.all([receive(mqtt, wireOf(1)), receive(mqtt, wireOf(2))]);
    assert.ok(performance.now() - started < 400);
    testMatch.same(events, ['stopped false', 'handled 2']);
    // Stopped: a later message reaches nobody.
    await receive(mqtt, wireOf(3));
    testMatch.same(events, ['stopped false', 'handled 2']);
    assert.equal(lines.filter((l) => l.level === 'error' || l.level === 'warn').length, 0);
  });

  test('[mqtt-t127] a stop from another handler, or from a callback a handler left behind, waits for the messages received', async () => {
    const mqtt = await open();
    const events: string[] = [];
    let release: () => void = () => undefined;
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    let late: Promise<void> | undefined;
    const sub = await mqtt.subscribe<number>({
      filters: 'orders/order-created',
      handler: async (m) => {
        if (m.data === 1) {
          // Runs after this handler ended, while the next message is handled.
          setTimeout(() => {
            late = sub.stop().then(() => {
              events.push('late stop');
            });
          }, 0);
          return;
        }
        await gate;
        events.push(`handled ${String(m.data)}`);
      },
    });
    const received = [receive(mqtt, wireOf(1)), receive(mqtt, wireOf(2))];
    await testTool.settle(20);
    testMatch.same(events, []);
    release();
    await Promise.all(received);
    await late;
    testMatch.same(events, ['handled 2', 'late stop']);

    // From the handler of another subscriber: it waits for the stopped one's messages.
    let open2: () => void = () => undefined;
    const gate2 = new Promise<void>((resolve) => {
      open2 = resolve;
    });
    const order: string[] = [];
    const slow = await mqtt.subscribe<number>({
      filters: 'orders/order-placed',
      handler: async () => {
        await gate2;
        order.push('slow handled');
      },
    });
    await mqtt.subscribe<number>({
      filters: 'orders/order-stopping',
      handler: async () => {
        await slow.stop();
        order.push('slow stopped');
      },
    });
    const first = mqtt.publish('orders/order-placed', { data: 1 });
    const second = mqtt.publish('orders/order-stopping', { data: 2 });
    await testTool.settle(20);
    open2();
    await Promise.all([first, second]);
    await mqtt.drain();
    testMatch.same(order, ['slow handled', 'slow stopped']);
  });

  test('[mqtt-t128] drain and close from a handler skip its own subscriber and wait for the others', async () => {
    const mqtt = await open();
    const events: string[] = [];
    let release: () => void = () => undefined;
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    await mqtt.subscribe<number>({
      filters: 'orders/order-placed',
      handler: async () => {
        await gate;
        events.push('other handled');
      },
    });
    await mqtt.subscribe<number>({
      filters: 'orders/order-created',
      handlerTimeoutMs: 500,
      handler: async (m, signal) => {
        if (m.data === 1) {
          await mqtt.drain();
          events.push(`drained ${String(signal.aborted)}`);
          return;
        }
        await mqtt.close();
        events.push(`closed ${String(signal.aborted)}`);
      },
    });
    const started = performance.now();
    const other = receive(mqtt, { ...wireOf(0), topic: 'orders/order-placed' });
    const first = receive(mqtt, wireOf(1));
    await testTool.settle(20);
    testMatch.same(events, []);
    release();
    await Promise.all([other, first]);
    testMatch.same(events, ['other handled', 'drained false']);
    const second = receive(mqtt, wireOf(2));
    void second;
    await testTool.settle(20);
    testMatch.same(events, ['other handled', 'drained false', 'closed false']);
    assert.equal(mqtt.isConnected, false);
    assert.ok(performance.now() - started < 400);
  });
});

describe('a stop or a close aborts the handlers', () => {
  const wireOf = (data: number, topic = 'orders/order-created'): MqttWireIncoming => ({
    topic,
    payload: Buffer.from(String(data)),
    qos: 1,
    isRetained: false,
    isDuplicate: false,
    headers: {},
  });

  /** A handler that records its signal and ends, rejecting, once the signal aborts. */
  const honouring =
    (signals: AbortSignal[]) =>
    (_m: unknown, signal: AbortSignal): Promise<void> => {
      signals.push(signal);
      return new Promise<void>((_resolve, reject) => {
        const end = (): void => {
          reject(signal.reason as Error);
        };
        if (signal.aborted) {
          end();
        } else {
          signal.addEventListener('abort', end, { once: true });
        }
      });
    };

  test("[mqtt-t192] a stop aborts the running handler and those of the messages held (MqttUnavailableError, op 'stop'); it ends at once and acknowledges them, nothing logged as failed", async () => {
    const mqtt = await open();
    const lines = logger.$testCapture();
    const signals: AbortSignal[] = [];
    const sub = await mqtt.subscribe<number>({
      filters: 'orders/order-created',
      handlerTimeoutMs: 60_000,
      handler: honouring(signals),
    });
    const received = [receive(mqtt, wireOf(1)), receive(mqtt, wireOf(2))];
    await testTool.until(() => signals.length === 1);
    const started = performance.now();
    await sub.stop();
    // Acknowledged: a stop on an open connection never holds the client.
    await Promise.all(received);
    assert.ok(performance.now() - started < 1000);
    assert.equal(signals.length, 2);
    for (const signal of signals) {
      assert.equal(signal.aborted, true);
      assert.ok(signal.reason instanceof MqttUnavailableError);
      assert.equal(signal.reason.params['op'], 'stop');
    }
    assert.equal(
      lines.some((l) => l.message === 'an MQTT message could not be handled'),
      false,
    );
    await mqtt.close();
  });

  test('[mqtt-t193] close() aborts the running handlers of the other subscribers, not the one that closes; an aborted message is not acknowledged', async () => {
    const mqtt = await open();
    const others: AbortSignal[] = [];
    await mqtt.subscribe<number>({
      filters: 'orders/order-placed',
      handlerTimeoutMs: 60_000,
      handler: honouring(others),
    });
    let closing: AbortSignal | undefined;
    let closed = false;
    await mqtt.subscribe<number>({
      filters: 'orders/order-closing',
      handlerTimeoutMs: 60_000,
      handler: async (_m, signal) => {
        closing = signal;
        await mqtt.close();
        closed = true;
      },
    });
    let isAcknowledged = false;
    void receive(mqtt, wireOf(1, 'orders/order-placed')).then(() => {
      isAcknowledged = true;
    });
    await testTool.until(() => others.length === 1);
    const started = performance.now();
    void receive(mqtt, wireOf(1, 'orders/order-closing'));
    await testTool.until(() => closed);
    assert.ok(performance.now() - started < 1000);
    assert.equal(others[0]?.aborted, true);
    assert.ok(others[0].reason instanceof MqttUnavailableError);
    assert.equal(closing?.aborted, false);
    await testTool.settle(20);
    // The server sends it again to the next session.
    assert.equal(isAcknowledged, false);
  });

  test('[mqtt-t256] shutdown disconnects after the drain deadline and leaves the late delivery unacknowledged', async () => {
    const mqtt = await open();
    const entered = Promise.withResolvers<AbortSignal>();
    const gate = Promise.withResolvers<undefined>();
    let acknowledged = 0;
    let handled = 0;
    await mqtt.subscribe({
      filters: 'orders/order-created',
      handlerTimeoutMs: 60_000,
      handler: (message, signal) => {
        handled++;
        entered.resolve(signal);
        return gate.promise.then(() => {
          throw new Error(String(message.data));
        });
      },
    });
    for (const data of [1, 2]) {
      void receive(mqtt, wireOf(data)).then(() => {
        acknowledged++;
      });
    }
    const signal = await entered.promise;
    const shutdown = new MqttHost().close({
      stage: 'shutdown',
      signal: new AbortController().signal,
      timeoutMs: 80,
    });
    onTestFinished(async () => {
      gate.resolve(undefined);
      await shutdown;
    });
    // The handler ignores its signal and waits for the gate: only the budget ends the shutdown.
    await shutdown;
    assert.equal(signal.aborted, true);
    assert.equal(mqtt.isConnected, false);
    gate.resolve(undefined);
    await gate.promise;
    // The chain is promise jobs only: one turn of the event loop runs it to its end.
    await testTool.flush();
    assert.equal(acknowledged, 0);
    assert.equal(handled, 1);
  });

  test('[mqtt-t267] a close without a budget waits for a handler that ignores its signal, past any drain cap', async () => {
    const mqtt = await open();
    const entered = Promise.withResolvers<AbortSignal>();
    const gate = Promise.withResolvers<undefined>();
    onTestFinished(() => {
      gate.resolve(undefined);
    });
    let finished = false;
    await mqtt.subscribe<number>({
      filters: 'orders/order-created',
      handlerTimeoutMs: 60_000,
      handler: async (_m, signal) => {
        entered.resolve(signal);
        await gate.promise;
        finished = true;
      },
    });
    void receive(mqtt, wireOf(1));
    const signal = await entered.promise;
    let isClosed = false;
    // Fake timers from here on: any drain cap the close set would fire on the advance below.
    vi.useFakeTimers();
    onTestFinished(() => {
      vi.useRealTimers();
    });
    const closing = mqtt.close().then(() => {
      isClosed = true;
    });
    assert.equal(signal.aborted, true);
    await vi.advanceTimersByTimeAsync(30_000);
    // Still open while the handler runs: the close waits for it, not for a fixed drain time.
    assert.equal(isClosed, false);
    assert.equal(mqtt.isConnected, true);
    vi.useRealTimers();
    gate.resolve(undefined);
    await closing;
    assert.equal(finished, true);
    assert.equal(mqtt.isConnected, false);
  });

  test('[mqtt-t194] a stop still waits, up to its time limit, for a handler that ignores its signal', async () => {
    const mqtt = await open();
    const signals: AbortSignal[] = [];
    let finished = false;
    const sub = await mqtt.subscribe<number>({
      filters: 'orders/order-created',
      handlerTimeoutMs: 60_000,
      handler: async (_m, signal) => {
        signals.push(signal);
        await testTool.settle(100);
        finished = true;
      },
    });
    const received = receive(mqtt, wireOf(1));
    await testTool.until(() => signals.length === 1);
    await sub.stop();
    assert.equal(signals[0]?.aborted, true);
    assert.equal(finished, true);
    await received;
    await mqtt.close();
  });
});
