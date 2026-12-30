import { afterEach, describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
import {
  HookSet,
  hub,
  logger,
  messagingHookTool,
  sourceHooks,
  type MessagingEndpoint,
  type MessagingHook,
} from '@leyyo/core';
import { testMatch, testTool } from '@leyyo/core/testing';
import { MemoryHub } from '@leyyo/common-testing';
import { mqtts, type MqttBase, type MqttHook } from '@leyyo/mqtt';
import { MqttMemory } from '@leyyo/mqtt/testing';

const EARLY = 'leyyo.core.hub.endpoints.early';

/** A connected memory MQTT connection, attached to the pool. */
async function openMemory(name: string): Promise<MqttMemory> {
  const db = MqttMemory.create(name).configure({}).attach();
  await db.connect();
  return db;
}

/** Counts how often the endpoints of a connection are read again. */
function countReads(db: MqttBase): { count: number } {
  const reads = { count: 0 };
  const view = db.$leyyo as { endpoints: MqttBase['$leyyo']['endpoints'] };
  const read = view.endpoints;
  view.endpoints = () => {
    reads.count += 1;
    return read();
  };
  return reads;
}

/** What a hook was told as declared: `role target`, sorted. */
function told(events: readonly MessagingEndpoint[]): string[] {
  return events.map((e) => `${e.role} ${e.target}`).sort();
}

afterEach(async () => {
  await hub.stop();
  hub.$testReset();
  mqtts.$testReset();
  sourceHooks.$testReset();
  messagingHookTool.$testReset();
  logger.$testReset();
});

describe('endpoints read again for a late hook (leyyo/common-mono docs/hooks.md, section 7.1)', () => {
  test('[mqtt-t371] a hook attached after the subscribers started and the publishers were declared learns them from the connections, with no warning of lost endpoints', async () => {
    const lines = logger.$testCapture();
    const db = await openMemory('late');
    const telemetry = await db.subscribe({
      filters: 'devices/+/telemetry',
      qos: 0,
      reason: 'stores the readings',
      handler: () => Promise.resolve(),
    });
    const alerts = await db.subscribe({
      filters: 'alerts/fire',
      group: 'alert-writer',
      handler: () => Promise.resolve(),
    });
    db.declare('devices/{deviceId}/commands');
    const reads = countReads(db);
    const declared: MessagingEndpoint[] = [];
    mqtts.hook({ endpointDeclared: (e) => void declared.push(e) });
    await testTool.settle();
    assert.equal(reads.count, 1);
    testMatch.same(told(declared), [
      'reader alerts/fire',
      'reader devices/+/telemetry',
      'writer devices/{deviceId}/commands',
    ]);
    testMatch.like(
      declared.find((e) => e.target === 'devices/+/telemetry'),
      {
        area: 'mqtt',
        tech: 'memory',
        source: 'late',
        mode: 'broadcast',
        isPattern: true,
        reason: 'stores the readings',
        details: { qos: 0 },
        kind: 'declared',
      },
    );
    testMatch.like(
      declared.find((e) => e.target === 'alerts/fire'),
      { group: 'alert-writer', mode: 'shared' },
    );
    testMatch.like(
      declared.find((e) => e.role === 'writer'),
      { isPattern: true },
    );
    testMatch.same(
      lines.filter((l) => l.error?.code === EARLY),
      [],
    );
    // Read once: a second hook takes what is declared from then on.
    mqtts.hook({});
    await testTool.settle();
    assert.equal(reads.count, 1);
    await telemetry.stop();
    await alerts.stop();
    await db.close();
  });

  test('[mqtt-t372] with no hook of the area nothing is read again and nothing is told, whatever else is attached', async () => {
    const lines = logger.$testCapture();
    const db = await openMemory('silent');
    const subscription = await db.subscribe({
      filters: 'alerts/fire',
      handler: () => Promise.resolve(),
    });
    db.declare('fleet/reboot');
    await db.publish('alerts/fire', { data: { id: 1 } });
    await testTool.settle();
    const reads = countReads(db);
    // A hook of another area raises the attach signal; the MQTT area still has none.
    new HookSet<MessagingHook>('broker', '@leyyo/mqtt-test').add({});
    await testTool.settle();
    assert.equal(reads.count, 0);
    testMatch.same(
      lines.filter((l) => l.error?.code === EARLY),
      [],
    );
    await subscription.stop();
    await db.close();
  });

  test('[mqtt-t373] only what lives is read again: not a subscriber that stopped, a publisher that only published, or a closed connection', async () => {
    const lines = logger.$testCapture();
    const db = await openMemory('living');
    const closed = await openMemory('closed');
    const stopped = await db.subscribe({
      filters: 'alerts/fire',
      handler: () => Promise.resolve(),
    });
    const subscription = await db.subscribe({
      filters: 'alerts/flood',
      handler: () => Promise.resolve(),
    });
    await stopped.stop();
    // Published, never declared: it is told as observed with its next message, not as declared.
    await db.publish('fleet/status', { data: { id: 1 } });
    db.declare('fleet/reboot');
    closed.declare('fleet/update');
    await closed.close();
    const declared: MessagingEndpoint[] = [];
    sourceHooks.hook({ endpointDeclared: (e: MessagingEndpoint) => void declared.push(e) });
    await testTool.settle();
    testMatch.same(told(declared), ['reader alerts/flood', 'writer fleet/reboot']);
    testMatch.same(
      lines.filter((l) => l.error?.code === EARLY),
      [],
    );
    await subscription.stop();
    await db.close();
  });

  test('[mqtt-t374] a closed connection gives nothing to a late hook; opened again, the writers it declared before the close are read again when the transport of the hub comes', async () => {
    const lines = logger.$testCapture();
    const db = await openMemory('reopened');
    db.declare('fleet/reboot');
    await db.close();
    testMatch.same(db.$leyyo.endpoints(), []);
    const declared: MessagingEndpoint[] = [];
    sourceHooks.hook({ endpointDeclared: (e: MessagingEndpoint) => void declared.push(e) });
    await testTool.settle();
    testMatch.same(declared, []);
    // No hook again, as in a process whose hub gets its transport late.
    sourceHooks.$testReset();
    messagingHookTool.$testReset();
    await db.connect();
    const subscription = await db.subscribe({
      filters: 'alerts/flood',
      handler: () => Promise.resolve(),
    });
    const central = MemoryHub.create();
    hub.use(central.transport());
    await testTool.settle();
    testMatch.same(
      central.sent
        .filter((s) => s.channel === 'mqtt.endpoint-declared')
        .map((s) => {
          const data = s.data as MessagingEndpoint;
          return `${data.role} ${data.target}`;
        })
        .sort(),
      ['reader alerts/flood', 'writer fleet/reboot'],
    );
    testMatch.same(
      lines.filter((l) => l.error?.code === EARLY),
      [],
    );
    await subscription.stop();
    await db.close();
  });

  test('[mqtt-t380] a late hook of one connection only is told what that connection does from then on, never what another one did or does; a later hook of the area learns the others alone', async () => {
    const lines = logger.$testCapture();
    const handler = (): Promise<void> => Promise.resolve();
    /** What a hook was told, each time: the event, the connection and the target. */
    const noted = (into: string[]): MqttHook => ({
      opened: (e) => void into.push(`opened ${e.name}`),
      closed: (e) => void into.push(`closed ${e.name}`),
      endpointDeclared: (e) => void into.push(`declared ${e.source} ${e.role} ${e.target}`),
      endpointObserved: (e) => void into.push(`observed ${e.source} ${e.role} ${e.target}`),
    });
    // The first connection works before anything takes its events.
    const plain = await openMemory('plain');
    const before = await plain.subscribe({ filters: 'alerts/fire', handler });
    plain.declare('fleet/reboot');
    await plain.publish('alerts/fire', { data: 1, template: 'alerts/fire' });
    await plain.drain();
    const reads = countReads(plain);

    const own: string[] = [];
    const hooked = MqttMemory.create('hooked').configure({}).hook(noted(own)).attach();
    await testTool.settle();
    // Its attach reads no other connection again, and there is nothing of its own to tell yet.
    assert.equal(reads.count, 0);
    testMatch.same(own, []);

    await hooked.connect();
    const flood = await hooked.subscribe({ filters: 'alerts/flood', handler });
    hooked.declare('fleet/update');
    await hooked.publish('alerts/flood', { data: 1, template: 'alerts/flood' });
    // The other connection goes on: a new subscriber, a new topic, a message on an old one.
    const smoke = await plain.subscribe({ filters: 'alerts/smoke', handler });
    plain.declare('fleet/status');
    await plain.publish('alerts/fire', { data: 2, template: 'alerts/fire' });
    await Promise.all([hooked.drain(), plain.drain()]);
    await testTool.settle();
    const told = [
      'declared hooked reader alerts/flood',
      'declared hooked writer fleet/update',
      'observed hooked reader alerts/flood',
      'observed hooked writer alerts/flood',
      'opened hooked',
    ];
    testMatch.same([...own].sort(), told);

    // The area's hook comes last: it learns the connection without hooks of its own, and the
    // endpoints of the other one are not told a second time.
    const area: string[] = [];
    mqtts.hook(noted(area));
    await testTool.settle();
    testMatch.same([...area].sort(), [
      'declared plain reader alerts/fire',
      'declared plain reader alerts/smoke',
      'declared plain writer fleet/reboot',
      'declared plain writer fleet/status',
    ]);
    testMatch.same([...own].sort(), told);
    testMatch.same(
      lines.filter((l) => l.error?.code === EARLY),
      [],
    );

    area.length = 0;
    own.length = 0;
    await Promise.all([before.stop(), smoke.stop(), flood.stop()]);
    await plain.close();
    await hooked.close();
    await testTool.settle();
    testMatch.same(area, ['closed plain']);
    testMatch.same(own, ['closed hooked']);
  });
});
