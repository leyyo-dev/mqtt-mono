import { afterAll, beforeAll, describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
import { testMatch, testTool } from '@leyyo/core/testing';
import {
  asl,
  callDeadline,
  callHandler,
  DeveloperError,
  messaging,
  messagingHookTool,
  sourceHooks,
  type MessagingEndpoint,
} from '@leyyo/core';
import { mqttCall, MqttUnavailableError, type MqttBase, type MqttMessage } from '@leyyo/mqtt';

/** A connected MQTT connection for the suite, with how to clean up afterwards. */
export interface MqttSuiteTarget {
  readonly mqtt: MqttBase;
  readonly dispose?: () => Promise<void>;
}

/** The suites set up in this process, so two set up in one millisecond still differ. */
let suiteCount = 0;

/**
 * Opens an MQTT connection; `prefix` is `t<pid>x<ms>n<count>` (the count of suites in this
 * process), so suites of other processes, of other test runs or set up in the same millisecond get
 * topics of their own.
 */
export type MqttSuiteFactory = (prefix: string) => Promise<MqttSuiteTarget>;

/** Waits until the check passes or the time is up. */

/** Collects the messages of a subscription. */
function collect<D>(into: MqttMessage<D>[]): (message: MqttMessage<D>) => Promise<void> {
  return (message) => {
    into.push(message);
    return Promise.resolve();
  };
}

/**
 * The behaviour every MQTT driver must have:
 * `mqttSuite(2, async (prefix) => ({ mqtt: ..., dispose: ... }), 10_000)`. The suite closes the
 * connection at the end, before `dispose`. On a connection without user properties (MQTT 3.1.1)
 * it checks that no header travels.
 */
export function mqttSuite(_file: number, create: MqttSuiteFactory, waitMs = 5000): void {
  // The first segment of every topic of the suite, unique per suite.
  const domain = `t${String(process.pid)}x${String(Date.now())}n${String(++suiteCount)}`;
  const topic = (name: string): string => `${domain}/${name}`;
  let target: MqttSuiteTarget | undefined;
  let mqtt: MqttBase;

  beforeAll(async () => {
    target = await create(domain);
    mqtt = target.mqtt;
  });

  afterAll(async () => {
    if (target === undefined) {
      return;
    }
    await mqtt.close();
    await target.dispose?.();
  });

  describe(`publish and subscribe`, () => {
    test(`[mqtt-t56] delivers the data, and with MQTT 5 the version, headers and correlation id`, async () => {
      const name = topic('orders/order-created');
      const got: MqttMessage<{ orderId: number }>[] = [];
      const correlations: (string | undefined)[] = [];
      const sub = await mqtt.subscribe<{ orderId: number }>({
        filters: name,
        handler: (m) => {
          got.push(m);
          correlations.push(asl.correlationId);
          return Promise.resolve();
        },
      });
      const headers = mqtt.hasProperties ? { tenant: 't1' } : undefined;
      await asl.run(
        'test',
        () =>
          mqtt.publish(name, {
            data: { orderId: 1 },
            dataVersion: 2,
            ...(headers === undefined ? {} : { headers }),
          }),
        { correlationId: 'corr-1' },
      );
      await testTool.until(() => got.length === 1, { timeoutMs: waitMs, intervalMs: 20 });
      testMatch.like(got[0], { topic: name, filter: name, data: { orderId: 1 }, qos: 1 });
      if (mqtt.hasProperties) {
        assert.equal(got[0]?.dataVersion, 2);
        testMatch.like(got[0].headers, { tenant: 't1', 'correlation-id': 'corr-1' });
        testMatch.same(correlations, ['corr-1']);
      } else {
        assert.equal(got[0]?.dataVersion, 1);
        testMatch.same(got[0].headers, {});
        assert.notDeepEqual(correlations, ['corr-1']);
      }
      testMatch.same(sub.filters, [name]);
      await sub.stop();
    });

    test(`[mqtt-t57] every subscriber gets every message, in order`, async () => {
      const a: number[] = [];
      const b: number[] = [];
      const subA = await mqtt.subscribe<number>({
        filters: topic('orders/order-paid'),
        handler: async (m) => {
          // A slow handler still sees the messages in the order they came.
          await new Promise((resolve) => setTimeout(resolve, 3 - m.data));
          a.push(m.data);
        },
      });
      const subB = await mqtt.subscribe<number>({
        filters: topic('+/order-paid'),
        handler: (m) => {
          b.push(m.data);
          return Promise.resolve();
        },
      });
      for (const data of [1, 2, 3]) {
        await mqtt.publish(topic('orders/order-paid'), { data });
      }
      await testTool.until(() => a.length === 3 && b.length === 3, {
        timeoutMs: waitMs,
        intervalMs: 20,
      });
      testMatch.same(a, [1, 2, 3]);
      testMatch.same(b, [1, 2, 3]);
      await subA.stop();
      await subB.stop();
    });

    test(`[mqtt-t58] + matches one segment, # the rest`, async () => {
      const plus: string[] = [];
      const hash: string[] = [];
      const subPlus = await mqtt.subscribe({
        filters: topic('devices/+/telemetry'),
        handler: (m) => {
          plus.push(m.topic);
          return Promise.resolve();
        },
      });
      const subHash = await mqtt.subscribe({
        filters: topic('alerts/#'),
        handler: (m) => {
          hash.push(m.topic);
          return Promise.resolve();
        },
      });
      await mqtt.publish(topic('devices/AB12/telemetry'), { data: 1 });
      await mqtt.publish(topic('devices/AB12/x/telemetry'), { data: 2 });
      await mqtt.publish(topic('devices/CD34/telemetry'), { data: 3 });
      await mqtt.publish(topic('alerts/fire/floor-2'), { data: 4 });
      await mqtt.publish(topic('alerts/smoke'), { data: 5 });
      await testTool.until(() => plus.length === 2 && hash.length === 2, {
        timeoutMs: waitMs,
        intervalMs: 20,
      });
      testMatch.same(plus, [topic('devices/AB12/telemetry'), topic('devices/CD34/telemetry')]);
      testMatch.same(hash, [topic('alerts/fire/floor-2'), topic('alerts/smoke')]);
      await subPlus.stop();
      await subHash.stop();
    });

    test(`[mqtt-t59] writes the messaging fields with the filter, and the topic in mqttCall`, async () => {
      const seen: Record<string, unknown>[] = [];
      const sub = await mqtt.subscribe({
        filters: topic('meters/+/reading'),
        qos: 0,
        handler: () => {
          seen.push({
            system: messaging.system,
            destination: messaging.destination,
            source: callHandler.source,
            topic: mqttCall.topic,
            qos: mqttCall.qos,
            isRetained: mqttCall.isRetained,
          });
          return Promise.resolve();
        },
      });
      await mqtt.publish(topic('meters/m-7/reading'), { data: 1, qos: 0 });
      await testTool.until(() => seen.length === 1, { timeoutMs: waitMs, intervalMs: 20 });
      testMatch.same(seen, [
        {
          system: 'mqtt',
          destination: topic('meters/+/reading'),
          source: topic('meters/+/reading'),
          topic: topic('meters/m-7/reading'),
          qos: 0,
          isRetained: false,
        },
      ]);
      await sub.stop();
    });

    test(`[mqtt-t60] reads and writes text and bytes`, async () => {
      const texts: MqttMessage<string>[] = [];
      const bytes: MqttMessage<Buffer>[] = [];
      const subText = await mqtt.subscribe({
        filters: topic('logs/line'),
        format: 'text',
        handler: collect(texts),
      });
      const subBytes = await mqtt.subscribe({
        filters: topic('images/frame'),
        format: 'binary',
        handler: collect(bytes),
      });
      await mqtt.publish(topic('logs/line'), { data: 'started', format: 'text' });
      await mqtt.publish(topic('images/frame'), {
        data: new Uint8Array([1, 2, 255]),
        format: 'binary',
      });
      await testTool.until(() => texts.length === 1 && bytes.length === 1, {
        timeoutMs: waitMs,
        intervalMs: 20,
      });
      assert.equal(texts[0]?.data, 'started');
      testMatch.same([...(bytes[0]?.data ?? [])], [1, 2, 255]);
      await subText.stop();
      await subBytes.stop();
    });

    test(`[mqtt-t61] a failing handler drops its message and gets the next one`, async () => {
      const name = topic('orders/order-failed');
      const got: number[] = [];
      const sub = await mqtt.subscribe<number>({
        filters: name,
        handler: (m) => {
          got.push(m.data);
          return m.data === 1 ? Promise.reject(new Error('broken')) : Promise.resolve();
        },
      });
      await mqtt.publish(name, { data: 1 });
      await mqtt.publish(name, { data: 2 });
      await testTool.until(() => got.length === 2, { timeoutMs: waitMs, intervalMs: 20 });
      testMatch.same(got, [1, 2]);
      await sub.stop();
    });

    test(`[mqtt-t62] a hung handler is given up after handlerTimeoutMs and the next message comes`, async () => {
      const name = topic('orders/order-hung');
      const got: number[] = [];
      const signals: AbortSignal[] = [];
      const sub = await mqtt.subscribe<number>({
        filters: name,
        handlerTimeoutMs: 50,
        handler: (m, signal) => {
          got.push(m.data);
          signals.push(signal);
          // The first message never ends; the driver must still take the next one.
          return m.data === 1 ? new Promise(() => undefined) : Promise.resolve();
        },
      });
      await mqtt.publish(name, { data: 1 });
      await mqtt.publish(name, { data: 2 });
      await testTool.until(() => got.length === 2, { timeoutMs: waitMs, intervalMs: 20 });
      testMatch.same(got, [1, 2]);
      assert.equal(signals[0]?.aborted, true);
      await sub.stop();
    });

    test(`[mqtt-t63] a handler subscribes and publishes on its own connection without hanging`, async () => {
      const request = topic('orders/order-asked');
      const reply = topic('orders/order-answered');
      const replies: MqttMessage<number>[] = [];
      const finished: boolean[] = [];
      let replySub: Awaited<ReturnType<MqttBase['subscribe']>> | undefined;
      const sub = await mqtt.subscribe<number>({
        filters: request,
        // Short: a call that waits for an acknowledgement behind the running message times out.
        handlerTimeoutMs: 1000,
        handler: async (m, signal) => {
          replySub = await mqtt.subscribe<number>({ filters: reply, handler: collect(replies) });
          await mqtt.publish(reply, { data: m.data * 10, qos: 1 });
          finished.push(!signal.aborted);
        },
      });
      await mqtt.publish(request, { data: 4, qos: 1 });
      await testTool.until(() => replies.length === 1, { timeoutMs: waitMs, intervalMs: 20 });
      testMatch.same(finished, [true]);
      assert.equal(replies[0]?.data, 40);
      await replySub?.stop();
      await sub.stop();
    });

    test(`[mqtt-t64] a handler stops its own subscription without waiting for itself`, async () => {
      const name = topic('orders/order-stopped');
      const other = topic('orders/order-other');
      const got: number[] = [];
      const others: MqttMessage<number>[] = [];
      const finished: boolean[] = [];
      const sub = await mqtt.subscribe<number>({
        filters: name,
        // Short: a stop that waits for its own handler times out.
        handlerTimeoutMs: 1000,
        handler: async (m, signal) => {
          got.push(m.data);
          await sub.stop();
          finished.push(!signal.aborted);
        },
      });
      const otherSub = await mqtt.subscribe<number>({ filters: other, handler: collect(others) });
      await mqtt.publish(name, { data: 1, qos: 1 });
      await testTool.until(() => finished.length === 1, { timeoutMs: waitMs, intervalMs: 20 });
      testMatch.same(finished, [true]);
      // The connection goes on reading, and the stopped subscription gets nothing more.
      await mqtt.publish(name, { data: 2, qos: 1 });
      await mqtt.publish(other, { data: 3, qos: 1 });
      await testTool.until(() => others.length === 1, { timeoutMs: waitMs, intervalMs: 20 });
      testMatch.same(got, [1]);
      // A second stop, from outside, is a no-op.
      await sub.stop();
      await otherSub.stop();
    });
  });

  describe(`deadline of a message`, () => {
    test(`[mqtt-t291] a message in time gives its handler the time left; the publishing call's deadline is not taken`, async () => {
      const name = topic('jobs/report-asked');
      if (!mqtt.hasProperties) {
        // MQTT 3.1.1 has no place for it: refused, never sent without it.
        await assert.rejects(
          mqtt.publish(name, { data: 1, deadline: Date.now() + 60_000 }),
          testMatch.error({ code: 'leyyo.mqtt.no-properties' }),
        );
        return;
      }
      const got: MqttMessage<number>[] = [];
      const lefts: (number | undefined)[] = [];
      const sub = await mqtt.subscribe<number>({
        filters: name,
        handler: (m) => {
          got.push(m);
          lefts.push(callDeadline.remainingMs);
          return Promise.resolve();
        },
      });
      const at = new Date(Date.now() + 60_000);
      await mqtt.publish(name, { data: 1, deadline: at });
      // A call with a short deadline of its own publishes without one: the message has none.
      await asl.run('test', async () => {
        callDeadline.set(30_000);
        await mqtt.publish(name, { data: 2 });
      });
      await testTool.until(() => got.length === 2, { timeoutMs: waitMs, intervalMs: 20 });
      assert.equal(got[0]?.headers['deadline'], at.toISOString());
      assert.ok(lefts[0] !== undefined && lefts[0] > 0 && lefts[0] <= 60_000);
      assert.equal(got[1]?.headers['deadline'], undefined);
      assert.equal(lefts[1], undefined);
      await sub.stop();
    });

    test(`[mqtt-t292] a message past its deadline is not handled, and the next one comes`, async () => {
      if (!mqtt.hasProperties) {
        return;
      }
      const name = topic('jobs/report-late');
      const got: number[] = [];
      const sub = await mqtt.subscribe<number>({
        filters: name,
        handler: (m) => {
          got.push(m.data);
          return Promise.resolve();
        },
      });
      await mqtt.publish(name, { data: 1, deadline: Date.now() - 1000 });
      await mqtt.publish(name, { data: 2, deadline: new Date(Date.now() + 60_000) });
      await mqtt.publish(name, { data: 3 });
      await testTool.until(() => got.length === 2, { timeoutMs: waitMs, intervalMs: 20 });
      testMatch.same(got, [2, 3]);
      await sub.stop();
    });

    test(`[mqtt-t293] refuses a deadline header written by hand and a deadline that is no time`, async () => {
      await assert.rejects(
        mqtt.publish(topic('x'), { data: 1, headers: { Deadline: '2026-12-19T10:15:00Z' } }),
        testMatch.error({ code: 'leyyo.mqtt.reserved-header' }),
      );
      if (mqtt.hasProperties) {
        await assert.rejects(
          mqtt.publish(topic('x'), { data: 1, deadline: Number.NaN }),
          testMatch.error({ code: 'leyyo.core.call-deadline.invalid-time' }),
        );
      }
    });
  });

  describe(`subscribers of the pod`, () => {
    test(`[mqtt-t289] a subscriber is listed running, with the message in hand, and is gone after its stop`, async () => {
      const name = topic('reports/report-held');
      let release: () => void = () => undefined;
      const held = new Promise<void>((resolve) => {
        release = resolve;
      });
      let begun = 0;
      const sub = await mqtt.subscribe<number>({
        filters: name,
        handler: async () => {
          begun++;
          await held;
        },
      });
      const mine = (): readonly { filters: readonly string[] }[] =>
        mqtt.subscribers().filter((s) => s.filters.includes(name));
      // Not awaited before the release: MQTT.js reads the PUBACK only after the handler ends.
      let publishing: Promise<void> = Promise.resolve();
      try {
        testMatch.same(mine(), [{ filters: [name], status: 'running', handling: 0 }]);
        publishing = mqtt.publish(name, { data: 1 });
        await testTool.until(() => begun === 1, { timeoutMs: waitMs, intervalMs: 20 });
        testMatch.same(mine(), [{ filters: [name], status: 'running', handling: 1 }]);
      } finally {
        release();
        await publishing;
        await sub.stop();
      }
      assert.equal(mine().length, 0);
    });
  });

  describe(`retained messages`, () => {
    test(`[mqtt-t65] a retained message reaches a later subscriber, until it is cleared`, async () => {
      const name = topic('settings/level');
      await mqtt.publish(name, { data: 'debug', format: 'text', retain: true });
      const first: MqttMessage<string>[] = [];
      const subFirst = await mqtt.subscribe({
        filters: name,
        format: 'text',
        handler: collect(first),
      });
      await testTool.until(() => first.length === 1, { timeoutMs: waitMs, intervalMs: 20 });
      testMatch.like(first[0], { data: 'debug', isRetained: true });
      await subFirst.stop();
      await mqtt.clearRetained(name);
      const later: MqttMessage<string>[] = [];
      const subLater = await mqtt.subscribe({
        filters: name,
        format: 'text',
        handler: collect(later),
      });
      await mqtt.publish(name, { data: 'live', format: 'text' });
      await testTool.until(() => later.length === 1, { timeoutMs: waitMs, intervalMs: 20 });
      testMatch.same(
        later.map((m) => m.data),
        ['live'],
      );
      await subLater.stop();
    });
  });

  describe(`a hook attached late`, () => {
    test(`[mqtt-t379] a hook attached after the subscribers started learns their filters and the declared topics once, and what is subscribed, read and published from then on`, async () => {
      const got: string[] = [];
      const handler = (m: MqttMessage): Promise<void> => {
        got.push(m.filter);
        return Promise.resolve();
      };
      const telemetry = topic('late/+/telemetry');
      const template = topic('late/{deviceId}/telemetry');
      const commands = topic('late/{deviceId}/commands');
      const alerts = topic('late/alerts');
      const early = await mqtt.subscribe({
        filters: telemetry,
        reason: 'stores the readings',
        handler,
      });
      mqtt.declare(commands);
      try {
        /** What the hook was told of this connection, each time: `role target`. */
        const declared: string[] = [];
        const observed: string[] = [];
        const events: MessagingEndpoint[] = [];
        const note = (into: string[]) => (e: MessagingEndpoint) => {
          if (e.source === mqtt.name) {
            into.push(`${e.role} ${e.target}`);
            events.push(e);
          }
        };
        // The endpoints declared before it are read again from the connection.
        sourceHooks.hook({ endpointDeclared: note(declared), endpointObserved: note(observed) });
        const before = [`reader ${telemetry}`, `writer ${commands}`];
        await testTool.until(() => declared.length >= 2, { timeoutMs: waitMs, intervalMs: 20 });
        testMatch.same([...declared].sort(), before);
        testMatch.like(
          events.find((e) => e.role === 'reader'),
          {
            area: 'mqtt',
            tech: mqtt.tech,
            isPattern: true,
            mode: 'broadcast',
            reason: 'stores the readings',
            kind: 'declared',
          },
        );
        testMatch.same(observed, []);
        const late = await mqtt.subscribe({ filters: alerts, handler });
        try {
          for (const device of ['a1', 'b2']) {
            await mqtt.publish(topic(`late/${device}/telemetry`), { data: 1, template });
          }
          await mqtt.publish(alerts, { data: 1, template: alerts });
          await testTool.until(() => got.length === 3, { timeoutMs: waitMs, intervalMs: 20 });
          await testTool.settle(50);
        } finally {
          await late.stop();
        }
        // Each once, however often it is used.
        testMatch.same([...declared].sort(), [...before, `reader ${alerts}`].sort());
        testMatch.same(
          [...observed].sort(),
          [
            `reader ${telemetry}`,
            `reader ${alerts}`,
            `writer ${template}`,
            `writer ${alerts}`,
          ].sort(),
        );
        testMatch.same([...got].sort(), [telemetry, telemetry, alerts].sort());
      } finally {
        sourceHooks.$testReset();
        messagingHookTool.$testReset();
        await early.stop();
      }
    });
  });

  describe(`checks`, () => {
    test(`[mqtt-t66] refuses bad topics, filters, headers and a filter subscribed twice`, async () => {
      const handler = (): Promise<void> => Promise.resolve();
      await assert.rejects(mqtt.publish('Orders/x', { data: 1 }), DeveloperError);
      await assert.rejects(mqtt.publish('orders', { data: 1 }), DeveloperError);
      await assert.rejects(mqtt.publish(topic('+'), { data: 1 }), DeveloperError);
      await assert.rejects(
        mqtt.publish(topic('x'), { data: 1, headers: { 'Correlation-Id': 'mine' } }),
        DeveloperError,
      );
      await assert.rejects(
        mqtt.publish(topic('x'), { data: 1, format: 'text' }),
        testMatch.error({ code: 'leyyo.mqtt.invalid-data' }),
      );
      await assert.rejects(mqtt.subscribe({ filters: [], handler }), DeveloperError);
      await assert.rejects(
        mqtt.subscribe({ filters: topic('#/x'), handler }),
        testMatch.error({ code: 'leyyo.mqtt.invalid-filter' }),
      );
      const sub = await mqtt.subscribe({ filters: topic('twice'), handler });
      await assert.rejects(
        mqtt.subscribe({ filters: topic('twice'), handler }),
        testMatch.error({ code: 'leyyo.mqtt.duplicate-filter' }),
      );
      await sub.stop();
      if (!mqtt.hasProperties) {
        await assert.rejects(
          mqtt.publish(topic('x'), { data: 1, headers: { tenant: 't1' } }),
          testMatch.error({ code: 'leyyo.mqtt.no-properties' }),
        );
      }
    });

    test(`[mqtt-t67] answers a ping, and fails with MqttUnavailableError once closed`, async () => {
      await mqtt.ping();
      await mqtt.close();
      await assert.rejects(mqtt.ping(), MqttUnavailableError);
      await assert.rejects(mqtt.publish(topic('late'), { data: 1 }), MqttUnavailableError);
      await mqtt.connect();
      assert.equal(mqtt.isConnected, true);
    });
  });
  // Last: it closes the connection of the suite.
  describe(`draining and closing from a handler`, () => {
    test(`[mqtt-t68] a handler drains and closes its own connection without waiting for itself`, async () => {
      const name = topic('orders/order-closing');
      const finished: string[] = [];
      await mqtt.subscribe<number>({
        filters: name,
        // Short: a drain or a close that waits for its own handler times out.
        handlerTimeoutMs: 1000,
        handler: async (m, signal) => {
          if (m.data === 1) {
            await mqtt.drain();
            finished.push(`drained ${String(signal.aborted)}`);
            return;
          }
          await mqtt.close();
          finished.push(`closed ${String(signal.aborted)}`);
        },
      });
      await mqtt.publish(name, { data: 1, qos: 1 });
      await testTool.until(() => finished.length === 1, { timeoutMs: waitMs, intervalMs: 20 });
      await mqtt.publish(name, { data: 2, qos: 1 });
      await testTool.until(() => finished.length === 2, { timeoutMs: waitMs, intervalMs: 20 });
      testMatch.same(finished, ['drained false', 'closed false']);
      assert.equal(mqtt.isConnected, false);
    });
  });
}
