import { afterEach, describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
import {
  catalog,
  config,
  connections,
  developerWarnings,
  Fqn,
  Input,
  Lazy,
  lazyRecords,
  logger,
  Output,
  testResets,
  type AnyClass,
  type LazyRecord,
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
  catalog.$testReset();
  developerWarnings.$testReset();
  logger.$testReset();
  await testResets.$testRun();
});

/** What the recorded subscribers of this file got: the method and the data. */
const got: string[] = [];

/** The filters of a subscriber class: telemetry with a group, and a list of status filters. */
interface Declaration {
  readonly telemetry: string;
  readonly statuses: readonly string[];
}

/** Defines the class of a `@Lazy()` subscriber under an FQN, as its module would when imported. */
const defineSubscriber = (fqn: string, { telemetry, statuses }: Declaration): AnyClass => {
  @Fqn(fqn)
  @Lazy()
  @MqttSubscriber()
  class TelemetrySubscriber {
    @OnTopic(telemetry, { group: 'telemetry-writer' })
    @Input('string')
    @Output('undefined')
    received(data: string): Promise<void> {
      got.push(`received:${data}`);
      return Promise.resolve();
    }

    @OnTopic(statuses)
    @Input('string')
    @Output('undefined')
    changed(data: string): Promise<void> {
      got.push(`changed:${data}`);
      return Promise.resolve();
    }
  }
  return TelemetrySubscriber;
};

/** The `data` of a subscriber's record, as `leyyo extract` writes it: `@OnTopic`'s arguments. */
const dataOf = ({ telemetry, statuses }: Declaration): LazyRecord['data'] => ({
  options: {},
  methods: [
    { member: 'changed', args: [statuses] },
    { member: 'received', args: [telemetry, { group: 'telemetry-writer' }] },
  ],
});

interface RecordedSubscriber {
  readonly fqn: string;
  readonly declaration: Declaration;
  /** How many times its file was imported. */
  loads: number;
}

let sequence = 0;

/**
 * Registers the record of a `@Lazy()` subscriber, as `src/leyyo/gen/lazy.ts` does: `recorded` is
 * what `leyyo extract` read from the class, `declared` what the class declares when it is imported
 * (they differ for a stale record). Every call gives a new FQN and filters: the catalog and the
 * registry are global.
 */
const recordedSubscriber = (
  declared: (recorded: Declaration) => Declaration = (recorded) => recorded,
): RecordedSubscriber => {
  sequence++;
  const n = String(sequence);
  const declaration: Declaration = {
    telemetry: `devices${n}/+/telemetry`,
    statuses: [`devices${n}/+/status`, `gateways${n}/+/status`],
  };
  const subscriber: RecordedSubscriber = {
    fqn: `test.lazy-record.Telemetry${n}Subscriber`,
    declaration,
    loads: 0,
  };
  let isDefined = false;
  const data = dataOf(declaration);
  lazyRecords.register({
    fqn: subscriber.fqn,
    kind: 'mqtt-subscriber',
    file: `src/telemetry-${n}.subscriber.ts`,
    data,
    hash: lazyRecords.hashOf('mqtt-subscriber', data),
    load: async () => {
      subscriber.loads++;
      await testTool.settle(5);
      // A module evaluates once.
      if (!isDefined) {
        defineSubscriber(subscriber.fqn, declared(declaration));
        isDefined = true;
      }
    },
  });
  return subscriber;
};

/** The stale-record warnings about the FQN among the captured lines. */
const staleOf = (lines: ReturnType<typeof logger.$testCapture>, fqn: string): number =>
  lines.filter(
    (l) => l.error?.code === 'leyyo.core.lazy.stale.record' && l.error.params?.['fqn'] === fqn,
  ).length;

/** The codes of the errors of the messages that failed. */
const failures = (lines: ReturnType<typeof logger.$testCapture>): (string | undefined)[] =>
  lines
    .filter((l) => l.level === 'error' && l.message === 'an MQTT message could not be handled')
    .map((l) => l.error?.code);

describe('a subscriber of @Lazy()', () => {
  test('[mqtt-t215] subscribes each @OnTopic method of its record with its own options at start, and its file loads once on its first message', async () => {
    config.load({ sources: [testTool.source()] });
    const lines = logger.$testCapture();
    const subscriber = recordedSubscriber();
    const { telemetry, statuses } = subscriber.declaration;
    const main = MqttMemory.create().configure({ eager: false }).attach();
    const host = new MqttHost();
    await host.connect();
    await host.serve();
    try {
      assert.equal(main.isConnected, true);
      assert.equal(connections.find('mqtt', 'main')?.hasInbound, true);
      // One subscription per method, as a decorated class has: the group of its own @OnTopic.
      testMatch.same(
        mqttSubscribers.list().map((s) => [s.filters, s.group]),
        [
          [[...statuses], undefined],
          [[telemetry], 'telemetry-writer'],
        ],
      );
      assert.equal(subscriber.loads, 0);

      const n = subscriber.fqn.replace(/\D/g, '');
      await main.publish(`devices${n}/d-1/telemetry`, { data: 'a' });
      await main.publish(`gateways${n}/g-1/status`, { data: 'b' });
      await main.drain();
      testMatch.same(got.slice(-2).sort(), ['changed:b', 'received:a']);
      assert.equal(subscriber.loads, 1);
      assert.equal(lines.filter((l) => l.message === 'lazy subscriber loaded').length, 1);
      // The class declares what its record holds (the arguments of @OnTopic as written).
      assert.equal(staleOf(lines, subscriber.fqn), 0);
      testMatch.same(failures(lines), []);
    } finally {
      await host.close();
    }
  });

  test('[mqtt-t216] a stale record warns and fails the messages of a filter its class no longer handles; a class loaded at start is mounted eagerly; a second declaration or a record without a filter stops the start', async () => {
    config.load({ sources: [testTool.source()] });
    const lines = logger.$testCapture();
    // `leyyo extract` was not run after a status filter of the class was dropped.
    const stale = recordedSubscriber((recorded) => ({
      ...recorded,
      statuses: recorded.statuses.slice(0, 1),
    }));
    const n = stale.fqn.replace(/\D/g, '');
    const main = MqttMemory.create().configure({}).attach();
    const host = new MqttHost();
    await host.connect();
    await host.serve();
    try {
      await main.publish(`gateways${n}/g-1/status`, { data: 'x' });
      await main.drain();
      assert.equal(stale.loads, 1);
      assert.equal(staleOf(lines, stale.fqn), 1);
      // Not passed unhandled: a failed handler.
      testMatch.same(failures(lines), ['leyyo.mqtt.lazy-filters-mismatch']);
      await main.publish(`devices${n}/d-1/status`, { data: 'kept' });
      await main.drain();
      assert.equal(got.at(-1), 'changed:kept');
    } finally {
      await host.close();
    }

    // Loaded at start (`LEYYO_LAZY=off`, or imported by other code): mounted from its class, with
    // the filters of the class, and its record compared with it there.
    await mqttSubscribers.stop();
    connections.$testReset();
    mqttSubscribers.$testReset();
    mqtts.$testReset();
    const loaded = recordedSubscriber((recorded) => ({
      ...recorded,
      telemetry: `${recorded.telemetry}-declared`,
    }));
    await catalog.resolve(loaded.fqn);
    MqttMemory.create().configure({}).attach();
    const again = new MqttHost();
    await startHost(again);
    try {
      const filters = mqttSubscribers.list().flatMap((s) => s.filters);
      assert.equal(
        filters.includes(`${loaded.declaration.telemetry}-declared`),
        true,
        filters.join(),
      );
      assert.equal(filters.includes(loaded.declaration.telemetry), false, filters.join());
      assert.equal(staleOf(lines, loaded.fqn), 1);
      assert.equal(loaded.loads, 1);
    } finally {
      await again.close();
    }

    await mqttSubscribers.stop();
    connections.$testReset();
    mqttSubscribers.$testReset();
    mqtts.$testReset();
    const twice = recordedSubscriber();
    mqttSubscribers.lazy(twice.fqn, {
      filters: [twice.declaration.telemetry, ...twice.declaration.statuses],
    });
    MqttMemory.create().configure({}).attach();
    assert.equal(
      await testTool.rejectionCodeOf(startHost(new MqttHost())),
      'leyyo.mqtt.duplicate-subscriber',
    );
    assert.equal(twice.loads, 0);

    await mqttSubscribers.stop();
    connections.$testReset();
    mqttSubscribers.$testReset();
    mqtts.$testReset();
    catalog.$testReset();
    const data = { options: {}, methods: [] };
    lazyRecords.register({
      fqn: 'test.lazy-record.EmptySubscriber',
      kind: 'mqtt-subscriber',
      file: 'src/empty.subscriber.ts',
      data,
      hash: lazyRecords.hashOf('mqtt-subscriber', data),
      load: () => Promise.resolve(),
    });
    MqttMemory.create().configure({}).attach();
    assert.equal(
      await testTool.rejectionCodeOf(startHost(new MqttHost())),
      'leyyo.mqtt.no-filters',
    );
  });
});
