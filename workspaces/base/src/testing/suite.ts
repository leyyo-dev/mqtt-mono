import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { asl, DeveloperError, messaging } from '@leyyo/core';
import { mqttCall, MqttUnavailableError, type MqttBase, type MqttMessage } from '@leyyo/mqtt';

/** A connected MQTT connection for the suite, with how to clean up afterwards. */
export interface MqttSuiteTarget {
  readonly mqtt: MqttBase;
  readonly dispose?: () => Promise<void>;
}

/** Opens an MQTT connection; `prefix` is unique per call, so suites never share topics. */
export type MqttSuiteFactory = (prefix: string) => Promise<MqttSuiteTarget>;

/** Waits until the check passes or the time is up. */
async function until(check: () => boolean, timeoutMs: number): Promise<void> {
  const end = Date.now() + timeoutMs;
  while (!check()) {
    if (Date.now() > end) {
      throw new DeveloperError(
        'leyyo.mqtt.testing.timed-out',
        `The MQTT suite waited ${String(timeoutMs)} ms in vain`,
        {
          timeoutMs,
          hint: 'The shared suite waits a bounded time for a message the driver should have delivered.',
          fix: 'Check that the server is up and the driver delivers to its subscribers; on a slow server raise the timeout of the test.',
        },
      );
    }
    await new Promise((resolve) => setTimeout(resolve, 20));
  }
}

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
export function mqttSuite(file: number, create: MqttSuiteFactory, waitMs = 5000): void {
  const n = String(file);
  // The first segment of every topic of the run, unique per run.
  const domain = `t${String(process.pid)}x${String(Date.now())}`;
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

  describe(`[${n}.1] publish and subscribe`, () => {
    it(`[${n}.1.1] delivers the data, and with MQTT 5 the version, headers and correlation id`, async () => {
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
      await until(() => got.length === 1, waitMs);
      expect(got[0]).toMatchObject({ topic: name, filter: name, data: { orderId: 1 }, qos: 1 });
      if (mqtt.hasProperties) {
        expect(got[0]?.dataVersion).toBe(2);
        expect(got[0]?.headers).toMatchObject({ tenant: 't1', 'correlation-id': 'corr-1' });
        expect(correlations).toEqual(['corr-1']);
      } else {
        expect(got[0]?.dataVersion).toBe(1);
        expect(got[0]?.headers).toEqual({});
        expect(correlations).not.toEqual(['corr-1']);
      }
      expect(sub.filters).toEqual([name]);
      await sub.stop();
    });

    it(`[${n}.1.2] every subscriber gets every message, in order`, async () => {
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
      await until(() => a.length === 3 && b.length === 3, waitMs);
      expect(a).toEqual([1, 2, 3]);
      expect(b).toEqual([1, 2, 3]);
      await subA.stop();
      await subB.stop();
    });

    it(`[${n}.1.3] + matches one segment, # the rest`, async () => {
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
      await until(() => plus.length === 2 && hash.length === 2, waitMs);
      expect(plus).toEqual([topic('devices/AB12/telemetry'), topic('devices/CD34/telemetry')]);
      expect(hash).toEqual([topic('alerts/fire/floor-2'), topic('alerts/smoke')]);
      await subPlus.stop();
      await subHash.stop();
    });

    it(`[${n}.1.4] writes the messaging fields with the filter, and the topic in mqttCall`, async () => {
      const seen: Record<string, unknown>[] = [];
      const sub = await mqtt.subscribe({
        filters: topic('meters/+/reading'),
        qos: 0,
        handler: () => {
          seen.push({
            system: messaging.system,
            destination: messaging.destination,
            topic: mqttCall.topic,
            qos: mqttCall.qos,
            isRetained: mqttCall.isRetained,
          });
          return Promise.resolve();
        },
      });
      await mqtt.publish(topic('meters/m-7/reading'), { data: 1, qos: 0 });
      await until(() => seen.length === 1, waitMs);
      expect(seen).toEqual([
        {
          system: 'mqtt',
          destination: topic('meters/+/reading'),
          topic: topic('meters/m-7/reading'),
          qos: 0,
          isRetained: false,
        },
      ]);
      await sub.stop();
    });

    it(`[${n}.1.5] reads and writes text and bytes`, async () => {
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
      await until(() => texts.length === 1 && bytes.length === 1, waitMs);
      expect(texts[0]?.data).toBe('started');
      expect([...(bytes[0]?.data ?? [])]).toEqual([1, 2, 255]);
      await subText.stop();
      await subBytes.stop();
    });

    it(`[${n}.1.6] a failing handler drops its message and gets the next one`, async () => {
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
      await until(() => got.length === 2, waitMs);
      expect(got).toEqual([1, 2]);
      await sub.stop();
    });

    it(`[${n}.1.7] a hung handler is given up after handlerTimeoutMs and the next message comes`, async () => {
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
      await until(() => got.length === 2, waitMs);
      expect(got).toEqual([1, 2]);
      expect(signals[0]?.aborted).toBe(true);
      await sub.stop();
    });
  });

  describe(`[${n}.2] retained messages`, () => {
    it(`[${n}.2.1] a retained message reaches a later subscriber, until it is cleared`, async () => {
      const name = topic('settings/level');
      await mqtt.publish(name, { data: 'debug', format: 'text', retain: true });
      const first: MqttMessage<string>[] = [];
      const subFirst = await mqtt.subscribe({
        filters: name,
        format: 'text',
        handler: collect(first),
      });
      await until(() => first.length === 1, waitMs);
      expect(first[0]).toMatchObject({ data: 'debug', isRetained: true });
      await subFirst.stop();
      await mqtt.clearRetained(name);
      const later: MqttMessage<string>[] = [];
      const subLater = await mqtt.subscribe({
        filters: name,
        format: 'text',
        handler: collect(later),
      });
      await mqtt.publish(name, { data: 'live', format: 'text' });
      await until(() => later.length === 1, waitMs);
      expect(later.map((m) => m.data)).toEqual(['live']);
      await subLater.stop();
    });
  });

  describe(`[${n}.3] checks`, () => {
    it(`[${n}.3.1] refuses bad topics, filters, headers and a filter subscribed twice`, async () => {
      const handler = (): Promise<void> => Promise.resolve();
      await expect(mqtt.publish('Orders/x', { data: 1 })).rejects.toThrow(DeveloperError);
      await expect(mqtt.publish('orders', { data: 1 })).rejects.toThrow(DeveloperError);
      await expect(mqtt.publish(topic('+'), { data: 1 })).rejects.toThrow(DeveloperError);
      await expect(
        mqtt.publish(topic('x'), { data: 1, headers: { 'Correlation-Id': 'mine' } }),
      ).rejects.toThrow(DeveloperError);
      await expect(mqtt.publish(topic('x'), { data: 1, format: 'text' })).rejects.toThrow(
        expect.objectContaining({ code: 'leyyo.mqtt.invalid-data' }),
      );
      await expect(mqtt.subscribe({ filters: [], handler })).rejects.toThrow(DeveloperError);
      await expect(mqtt.subscribe({ filters: topic('#/x'), handler })).rejects.toThrow(
        expect.objectContaining({ code: 'leyyo.mqtt.invalid-filter' }),
      );
      const sub = await mqtt.subscribe({ filters: topic('twice'), handler });
      await expect(mqtt.subscribe({ filters: topic('twice'), handler })).rejects.toThrow(
        expect.objectContaining({ code: 'leyyo.mqtt.duplicate-filter' }),
      );
      await sub.stop();
      if (!mqtt.hasProperties) {
        await expect(
          mqtt.publish(topic('x'), { data: 1, headers: { tenant: 't1' } }),
        ).rejects.toThrow(expect.objectContaining({ code: 'leyyo.mqtt.no-properties' }));
      }
    });

    it(`[${n}.3.2] answers a ping, and fails with MqttUnavailableError once closed`, async () => {
      await mqtt.ping();
      await mqtt.close();
      await expect(mqtt.ping()).rejects.toThrow(MqttUnavailableError);
      await expect(mqtt.publish(topic('late'), { data: 1 })).rejects.toThrow(MqttUnavailableError);
      await mqtt.connect();
      expect(mqtt.isConnected).toBe(true);
    });
  });
}
