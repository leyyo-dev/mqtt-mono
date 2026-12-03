import { afterEach, describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
import {
  messagingHookTool,
  messagingPolicyTool,
  sourceHooks,
  systemInfo,
  type MessagingPolicy,
  type MessagingEndpoint,
  type SourceClosed,
  type SourceOpened,
} from '@leyyo/core';
import { testMatch, testTool } from '@leyyo/core/testing';
import { mqtts } from '@leyyo/mqtt';
import { MqttMemory, type MqttMemoryOptions } from '@leyyo/mqtt/testing';

afterEach(() => {
  mqtts.$testReset();
  sourceHooks.$testReset();
  messagingHookTool.$testReset();
});

describe('hooks (docs/hooks.md)', () => {
  test('[mqtt-t99] a hook object and a transport get opened and closed', async () => {
    const opened: SourceOpened[] = [];
    const closed: SourceClosed[] = [];
    const transport = testTool.transport();
    mqtts.hook({ opened: (e) => void opened.push(e), closed: (e) => void closed.push(e) });
    mqtts.hook(transport);
    const db = MqttMemory.create('sensors').configure({ hasProperties: false }).attach();
    await db.connect();
    await testTool.settle();
    assert.equal(opened.length, 1);
    testMatch.like(opened[0], {
      area: 'mqtt',
      tech: 'memory',
      name: 'sensors',
      given: 'options',
      fields: { hasProperties: false },
      omitted: [],
      hasNative: false,
    });
    assert.equal(opened[0]?.sharedWith, undefined);
    assert.equal(Number.isNaN(Date.parse(opened[0]?.openedAt ?? '')), false);
    await db.close();
    await testTool.settle();
    assert.equal(closed.length, 1);
    testMatch.like(closed[0], { area: 'mqtt', tech: 'memory', name: 'sensors' });
    assert.ok((closed[0]?.openMs ?? NaN) >= 0);
    testMatch.same(
      transport.sent.map((s) => s.channel),
      ['mqtt.opened', 'mqtt.closed'],
    );
    testMatch.same(transport.sent[0]?.data, opened[0]);
  });

  test('[mqtt-t100] without a hook nothing is built', async () => {
    let reads = 0;
    // A field only the hook's event reads, counting its reads.
    const probe = {
      get probe(): string {
        reads += 1;
        return 'probe';
      },
    };
    const db = MqttMemory.create()
      .configure(probe as MqttMemoryOptions)
      .attach();
    await db.connect();
    await db.close();
    await testTool.settle();
    testMatch.same(reads, 0);
    mqtts.hook({});
    await db.connect();
    await testTool.settle();
    assert.ok(reads > 0);
  });

  test('[mqtt-t101] closing a connection that never opened sends nothing', async () => {
    const closed: SourceClosed[] = [];
    mqtts.hook({ closed: (e) => void closed.push(e) });
    const db = MqttMemory.create().configure({}).attach();
    await db.close();
    await testTool.settle();
    assert.equal(closed.length, 0);
  });
});

describe('endpoints', () => {
  test('[mqtt-t102] a subscriber is declared at subscribe and observed at its first message; a publisher at its first publish', async () => {
    const declared: MessagingEndpoint[] = [];
    const observed: MessagingEndpoint[] = [];
    mqtts.hook({
      endpointDeclared: (e) => void declared.push(e),
      endpointObserved: (e) => void observed.push(e),
    });
    const db = MqttMemory.create('devices').configure({}).attach();
    await db.connect();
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
    await db.publish('devices/ab12/telemetry', {
      data: { t: 21 },
      template: 'devices/{deviceId}/telemetry',
    });
    await db.publish('devices/cd34/telemetry', {
      data: { t: 22 },
      template: 'devices/{deviceId}/telemetry',
    });
    await db.drain();
    await testTool.settle();
    testMatch.like(declared, [
      {
        area: 'mqtt',
        tech: 'memory',
        source: 'devices',
        role: 'reader',
        target: 'devices/+/telemetry',
        isPattern: true,
        mode: 'broadcast',
        reason: 'stores the readings',
        details: { qos: 0 },
        kind: 'declared',
      },
      {
        role: 'reader',
        target: 'alerts/fire',
        isPattern: false,
        group: 'alert-writer',
        mode: 'shared',
        details: { qos: 1 },
        kind: 'declared',
      },
    ]);
    assert.equal(declared[0]?.group, undefined);
    assert.equal(observed.length, 2);
    testMatch.like(
      observed,
      testMatch.someOf([
        {
          role: 'reader',
          target: 'devices/+/telemetry',
          kind: 'observed',
        },
        {
          role: 'writer',
          target: 'devices/{deviceId}/telemetry',
          isPattern: true,
          kind: 'observed',
        },
      ]),
    );
    // The concrete topics, which may name a device, are never reported.
    assert.doesNotMatch(JSON.stringify([...declared, ...observed]), /ab12|cd34/);
    await telemetry.stop();
    await alerts.stop();
    await db.close();
  });

  test('[mqtt-t255] publishes without a template are observed once per connection as (direct), never by their topics', async () => {
    const observed: MessagingEndpoint[] = [];
    mqtts.hook({ endpointObserved: (e) => void observed.push(e) });
    const devices = MqttMemory.create('devices').configure({}).attach();
    const alarms = MqttMemory.create('alarms').configure({}).attach();
    await devices.connect();
    await alarms.connect();
    await devices.publish('devices/ab12/commands', { data: { c: 1 } });
    await devices.publish('devices/cd34/commands', { data: { c: 2 } });
    await alarms.publish('alarms/ef56/raised', { data: { c: 3 } });
    await testTool.settle();
    testMatch.same(observed.map((e) => [e.source, e.role, e.target]).sort(), [
      ['alarms', 'writer', '(direct)'],
      ['devices', 'writer', '(direct)'],
    ]);
    assert.doesNotMatch(JSON.stringify(observed), /ab12|cd34|ef56/);
    await devices.close();
    await alarms.close();
  });

  test('[mqtt-t103] a filter or a template given by its policy: readers outside it are refused, the endpoints carry the policy, never a concrete topic', async () => {
    const declared: MessagingEndpoint[] = [];
    const observed: MessagingEndpoint[] = [];
    mqtts.hook({
      endpointDeclared: (e) => void declared.push(e),
      endpointObserved: (e) => void observed.push(e),
    });
    const self = systemInfo.serviceName ?? 'unknown';
    const closed: MessagingPolicy = {
      target: 'alerts/+',
      owner: 'alert-service',
      access: { readers: ['alarm-service'], writers: [] },
    };
    const telemetry: MessagingPolicy = { target: 'devices/+/telemetry', owner: self };
    const commands: MessagingPolicy = { target: 'devices/{deviceId}/commands', owner: self };
    const reboot: MessagingPolicy = { target: 'fleet/reboot', owner: self, isSensitive: true };
    const db = MqttMemory.create('policies').configure({}).attach();
    await db.connect();
    await assert.rejects(db.subscribe({ filters: closed, handler: () => Promise.resolve() }), {
      message: /not among the readers/,
    });
    assert.throws(
      () => {
        db.declare({ ...closed, target: 'alerts/fire' });
      },
      { message: /not among the writers/ },
    );
    db.declare(commands);
    const subscription = await db.subscribe({
      filters: [telemetry],
      handler: () => Promise.resolve(),
    });
    await db.publish('devices/ab12/telemetry', { data: { t: 21 } });
    await db.publish('devices/ab12/commands', { data: { op: 'on' }, template: commands });
    await db.publish(reboot, { data: {} });
    await db.drain();
    await testTool.settle();
    testMatch.like(declared, [
      {
        role: 'writer',
        target: 'devices/{deviceId}/commands',
        isPattern: true,
        policy: commands,
      },
      { role: 'reader', target: 'devices/+/telemetry', policy: telemetry },
    ]);
    testMatch.like(
      observed,
      testMatch.someOf([
        {
          role: 'reader',
          target: 'devices/+/telemetry',
          policy: telemetry,
        },
        { role: 'writer', target: '(direct)' },
        {
          role: 'writer',
          target: 'devices/{deviceId}/commands',
          policy: commands,
        },
        { role: 'writer', target: 'fleet/reboot', policy: reboot },
      ]),
    );
    assert.equal(observed.length, 4);
    assert.doesNotMatch(JSON.stringify([...declared, ...observed]), /ab12/);
    await subscription.stop();
    await db.close();
    messagingPolicyTool.$testReset();
  });

  test('[mqtt-t104] a command of the hub pauses a subscriber by its filter and a resume subscribes it again', async () => {
    const changes: string[] = [];
    mqtts.hook({
      endpointPaused: (e) => void changes.push(`paused ${e.target} ${e.change?.reason ?? ''}`),
      endpointResumed: (e) => void changes.push(`resumed ${e.target} ${e.change?.by ?? ''}`),
    });
    const db = MqttMemory.create('pausing').configure({}).attach();
    await db.connect();
    const got: number[] = [];
    const subscription = await db.subscribe({
      filters: ['devices/+/telemetry', 'alerts/fire'],
      handler: (message) => {
        got.push((message.data as { id: number }).id);
        return Promise.resolve();
      },
    });
    // Named by the filter as given, never by a concrete topic.
    await db.$leyyo.pauseReaders({ target: 'devices/ab12/telemetry' });
    await db.$leyyo.pauseReaders({ target: 'alerts/fire', reason: 'downstream is down' });
    await db.$leyyo.pauseReaders({ target: 'alerts/fire' });
    await db.publish('devices/ab12/telemetry', { data: { id: 1 } });
    await db.drain();
    await db.$leyyo.resumeReaders({ source: 'another-mqtt' });
    await db.publish('devices/ab12/telemetry', { data: { id: 2 } });
    await db.drain();
    await db.$leyyo.resumeReaders({ source: 'pausing', by: 'ops' });
    await db.publish('devices/ab12/telemetry', { data: { id: 3 } });
    await db.drain();
    await testTool.settle();
    testMatch.same(got, [3]);
    testMatch.same(changes, [
      'paused devices/+/telemetry downstream is down',
      'paused alerts/fire downstream is down',
      'resumed devices/+/telemetry ops',
      'resumed alerts/fire ops',
    ]);
    assert.doesNotMatch(JSON.stringify(changes), /ab12/);
    await subscription.stop();
    await db.close();
  });
});
