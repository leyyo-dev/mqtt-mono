import { afterEach, describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
import {
  config,
  connections,
  defineUnit,
  Fqn,
  Input,
  lazyEntry,
  logger,
  Output,
  testResets,
} from '@leyyo/core';
import { testMatch, testTool } from '@leyyo/core/testing';
import { MqttHost, mqtts, MqttSubscriber, mqttSubscribers, OnTopic } from '@leyyo/mqtt';
import { MqttMemory } from '@leyyo/mqtt/testing';

/** Runs both start hooks of the host, as the lifecycle does (`@OnBootstrap`, then `@OnServe`). */
async function startHost(host: MqttHost): Promise<void> {
  await host.connect();
  await host.serve();
}

afterEach(async () => {
  await mqttSubscribers.stop();
  connections.$testReset();
  mqttSubscribers.$testReset();
  mqtts.$testReset();
  config.$testReset();
  logger.$testReset();
  await testResets.$testRun();
});

/** What the lazy subscribers of this file got: the method and the data. */
const got: string[] = [];

/** How a lazy unit's entry behaves when it is imported. */
type Define = (fqn: string, filters: readonly [string, string]) => void;

/** Defines the subscriber class of a lazy subscriber, as its module would when imported. */
const defineSubscriber: Define = (fqn, [telemetry, status]) => {
  @Fqn(fqn)
  @MqttSubscriber()
  class TelemetrySubscriber {
    @OnTopic(telemetry)
    @Input('string')
    @Output('undefined')
    received(data: string): Promise<void> {
      got.push(`received:${data}`);
      return Promise.resolve();
    }

    @OnTopic(status)
    @Input('string')
    @Output('undefined')
    changed(data: string): Promise<void> {
      got.push(`changed:${data}`);
      return Promise.resolve();
    }
  }
  return TelemetrySubscriber;
};

interface LazyUnit {
  readonly fqn: string;
  /** The two filters its class handles: telemetry and status. */
  readonly filters: readonly [string, string];
  /** A topic of each filter. */
  readonly topics: readonly [string, string];
  /** How many times the unit's entry was imported. */
  imports: number;
  /** Whether its module defined the class (it evaluates once, like a module). */
  isDefined: boolean;
}

let sequence = 0;

/**
 * Defines a unit whose entry defines the subscriber when it is imported, counting the imports.
 * Every call gives a new FQN and filters: the catalog and the registry are global.
 */
const lazyUnit = (define: Define = defineSubscriber): LazyUnit => {
  sequence++;
  const n = String(sequence);
  const fqn = `test.lazy.Telemetry${n}Subscriber`;
  const filters = [`devices${n}/+/telemetry`, `devices${n}/+/status`] as const;
  const topics = [`devices${n}/d-1/telemetry`, `devices${n}/d-1/status`] as const;
  const unit: LazyUnit = { fqn, filters, topics, imports: 0, isDefined: false };
  defineUnit(`test.lazy.Telemetry${n}Unit`, {
    entries: {
      [fqn]: async () => {
        unit.imports++;
        // A real import resolves later; the messages that come meanwhile share it.
        await testTool.settle(5);
        // A module evaluates once: a later import() finds it, as one imported before the start.
        if (!unit.isDefined) {
          define(fqn, filters);
          unit.isDefined = true;
        }
      },
    },
  });
  return unit;
};

/** The error lines a failed message logged, with the code of the error. */
const failures = (lines: readonly { level: string; message: string }[]): string[] =>
  lines
    .filter((l) => l.level === 'error' && l.message === 'an MQTT message could not be handled')
    .map((l) => JSON.stringify(l));

describe('a lazy subscriber', () => {
  test('[mqtt-t210] subscribes at start without importing its class, which loads once on its first message', async () => {
    config.load({ sources: [testTool.source()] });
    const lines = logger.$testCapture();
    const unit = lazyUnit();
    const byEntry = lazyUnit();
    mqttSubscribers.lazy(unit.fqn, { filters: [...unit.filters], group: 'telemetry-writer' });
    mqttSubscribers.lazy(lazyEntry<object>(byEntry.fqn), { filters: [...byEntry.filters] });
    const main = MqttMemory.create().configure({ eager: false }).attach();
    const host = new MqttHost();
    await host.connect();
    await host.serve();
    try {
      // An inbound user: the connection opened at start and a subscription per filter runs.
      assert.equal(main.isConnected, true);
      assert.equal(connections.find('mqtt', 'main')?.hasInbound, true);
      testMatch.same(
        mqttSubscribers.list().map((s) => [s.filters, s.group]),
        [
          [[unit.filters[0]], 'telemetry-writer'],
          [[unit.filters[1]], 'telemetry-writer'],
          [[byEntry.filters[0]], undefined],
          [[byEntry.filters[1]], undefined],
        ],
      );
      testMatch.same([unit.imports, byEntry.imports], [0, 0]);

      await Promise.all(['a', 'b'].map((data) => main.publish(unit.topics[0], { data })));
      await main.publish(unit.topics[1], { data: 'c' });
      await main.drain();
      // Each message goes to the method of the filter it matched.
      testMatch.same([...got].sort(), ['changed:c', 'received:a', 'received:b']);
      assert.equal(unit.imports, 1);
      assert.equal(lines.filter((l) => l.message === 'lazy subscriber loaded').length, 1);

      await main.publish(byEntry.topics[1], { data: 'd' });
      await main.drain();
      assert.equal(got.at(-1), 'changed:d');
      testMatch.same([unit.imports, byEntry.imports], [1, 1]);
      testMatch.same(failures(lines), []);
    } finally {
      await host.close();
    }
  });

  test('[mqtt-t229] a declared lazy subscriber subscribes each filter as a decorated class subscribes each @OnTopic method', async () => {
    config.load({ sources: [testTool.source()] });
    const unit = lazyUnit();
    const eager = lazyUnit();
    mqttSubscribers.lazy(unit.fqn, { filters: [...unit.filters], group: 'telemetry-writer' });
    // The same class, decorated and imported before the start: one subscription per method.
    defineSubscriber(eager.fqn, eager.filters);
    eager.isDefined = true;
    const main = MqttMemory.create().configure({}).attach();
    const host = new MqttHost();
    await host.connect();
    await host.serve();
    try {
      const of = (filters: readonly string[]): (readonly string[])[] =>
        mqttSubscribers
          .list()
          .map((s) => s.filters)
          .filter((f) => f.some((filter) => filters.includes(filter)));
      testMatch.same(of(eager.filters), [[eager.filters[0]], [eager.filters[1]]]);
      testMatch.same(of(unit.filters), [[unit.filters[0]], [unit.filters[1]]]);
      assert.ok(
        mqttSubscribers
          .list()
          .filter((s) => unit.filters.some((f) => s.filters.includes(f)))
          .every((s) => s.group === 'telemetry-writer'),
      );
      // Each subscription hands its messages to the method of its filter, the class loaded once.
      await main.publish(unit.topics[0], { data: 'e' });
      await main.publish(unit.topics[1], { data: 'f' });
      await main.drain();
      testMatch.same(got.slice(-2).sort(), ['changed:f', 'received:e']);
      assert.equal(unit.imports, 1);
    } finally {
      await host.close();
    }
  });

  test('[mqtt-t211] its declaration is checked where it is made, and an FQN of no unit stops the start', async () => {
    const unit = lazyUnit();
    assert.equal(
      testTool.codeOf(() => {
        mqttSubscribers.lazy('not a fqn', { filters: ['devices/+/telemetry'] });
      }),
      'leyyo.mqtt.invalid-subscriber',
    );
    assert.equal(
      testTool.codeOf(() => {
        mqttSubscribers.lazy(unit.fqn, { filters: [] });
      }),
      'leyyo.mqtt.no-filters',
    );
    assert.equal(
      testTool.codeOf(() => {
        mqttSubscribers.lazy(unit.fqn, { filters: ['devices/#/telemetry'] });
      }),
      'leyyo.mqtt.invalid-filter',
    );
    mqttSubscribers.lazy(unit.fqn, { filters: [...unit.filters] });
    assert.equal(
      testTool.codeOf(() => {
        mqttSubscribers.lazy(unit.fqn, { filters: [...unit.filters] });
      }),
      'leyyo.mqtt.duplicate-subscriber',
    );
    mqttSubscribers.lazy('test.lazy.TypoSubscriber', { filters: ['typos/+/status'] });

    config.load({ sources: [testTool.source()] });
    MqttMemory.create().configure({}).attach();
    assert.equal(
      await testTool.rejectionCodeOf(startHost(new MqttHost())),
      'leyyo.mqtt.lazy-without-unit',
    );
    assert.equal(
      testTool.codeOf(() => {
        mqttSubscribers.lazy(lazyUnit().fqn, { filters: ['late/+/status'] });
      }),
      'leyyo.mqtt.lazy-after-start',
    );
    assert.equal(unit.imports, 0);
  });

  test('[mqtt-t212] a load that fails, or a class that does not fit, fails the message like a handler; the subscription runs on and the next message loads again', async () => {
    config.load({ sources: [testTool.source()] });
    const lines = logger.$testCapture();
    let isGone = true;
    const flaky = lazyUnit((fqn, filters) => {
      if (isGone) {
        throw new Error('Cannot find module ./telemetry.subscriber.ts');
      }
      defineSubscriber(fqn, filters);
    });
    const noSubscriber = lazyUnit((fqn) => {
      @Fqn(fqn)
      class TelemetryBuilder {}
      return TelemetryBuilder;
    });
    const otherFilters = lazyUnit((fqn, [telemetry]) => {
      defineSubscriber(fqn, [telemetry, 'others/+/status']);
    });
    const declaring = lazyUnit((fqn, [telemetry, status]) => {
      @Fqn(fqn)
      @MqttSubscriber()
      class DeclaringSubscriber {
        @OnTopic([telemetry, status], { qos: 0 })
        @Input('string')
        @Output('undefined')
        received(): Promise<void> {
          return Promise.resolve();
        }
      }
      return DeclaringSubscriber;
    });
    const early = lazyUnit();
    for (const unit of [flaky, noSubscriber, otherFilters, declaring, early]) {
      mqttSubscribers.lazy(unit.fqn, { filters: [...unit.filters], format: 'text' });
    }
    // Imported before the start by other code: the lazy declaration still holds.
    defineSubscriber(early.fqn, early.filters);
    early.isDefined = true;
    const main = MqttMemory.create().configure({}).attach();
    const host = new MqttHost();
    await host.connect();
    await host.serve();
    try {
      // The classes loaded by earlier tests stay in the registry and mount as decorated ones; the
      // early class is mounted once, as the lazy subscriber it is declared as.
      const filters = mqttSubscribers.list().flatMap((s) => s.filters);
      for (const unit of [flaky, noSubscriber, otherFilters, declaring, early]) {
        assert.equal(filters.filter((f) => f === unit.filters[0]).length, 1, unit.fqn);
      }

      await main.publish(flaky.topics[0], { data: 'lost', format: 'text' });
      await main.drain();
      testMatch.same(
        failures(lines).map((l) => l.includes('leyyo.mqtt.lazy-load-failed')),
        [true],
      );
      // The message is dropped (acknowledged); the subscription kept running.
      assert.equal(flaky.imports, 1);
      assert.ok(mqttSubscribers.list().some((s) => s.filters.includes(flaky.filters[0])));

      isGone = false;
      await main.publish(flaky.topics[0], { data: 'kept', format: 'text' });
      await main.drain();
      assert.equal(got.at(-1), 'received:kept');
      assert.equal(flaky.imports, 2);

      for (const [unit, code] of [
        [noSubscriber, 'leyyo.mqtt.lazy-not-a-subscriber'],
        [otherFilters, 'leyyo.mqtt.lazy-filters-mismatch'],
        [declaring, 'leyyo.mqtt.lazy-declared-twice'],
      ] as const) {
        const before = failures(lines).length;
        await main.publish(unit.topics[0], { data: 'x', format: 'text' });
        await main.drain();
        const after = failures(lines);
        assert.equal(after.length, before + 1, unit.fqn);
        assert.ok(after.at(-1)?.includes(code), after.at(-1) ?? code);
      }

      await main.publish(early.topics[0], { data: 'early', format: 'text' });
      await main.drain();
      assert.equal(got.at(-1), 'received:early');
    } finally {
      await host.close();
    }

    // A class with options on @OnTopic, imported before the start, stops it.
    await mqttSubscribers.stop();
    connections.$testReset();
    mqttSubscribers.$testReset();
    mqtts.$testReset();
    mqttSubscribers.lazy(declaring.fqn, { filters: [...declaring.filters] });
    MqttMemory.create().configure({}).attach();
    assert.equal(
      await testTool.rejectionCodeOf(startHost(new MqttHost())),
      'leyyo.mqtt.lazy-declared-twice',
    );
  });
});
