import { afterEach, describe, expect, it } from 'vitest';
import {
  messagingHookTool,
  messagingPolicyTool,
  sourceHooks,
  systemInfo,
  type HookTransport,
  type MessagingPolicy,
  type MessagingEndpoint,
  type MessagingEndpointStats,
  type SourceClosed,
  type SourceOpened,
} from '@leyyo/core';
import { mqtts } from '@leyyo/mqtt';
import { MqttMemory, type MqttMemoryOptions } from '@leyyo/mqtt/testing';

/** Waits until the hooks' calls, which are not awaited, ran. */
const settle = (): Promise<void> => new Promise((resolve) => setTimeout(resolve, 0));

/** A transport that keeps what it is sent. */
function fakeTransport(sent: { channel: string; data: object }[]): HookTransport {
  return {
    send: (channel, data) => {
      sent.push({ channel, data });
      return Promise.resolve();
    },
    request: () => Promise.reject(new Error('no request')),
    consume: () => Promise.resolve(() => Promise.resolve()),
  };
}

afterEach(() => {
  mqtts.$testReset();
  sourceHooks.$testReset();
  messagingHookTool.$testReset();
});

describe('[13.1] hooks (docs/hooks.md)', () => {
  it('[13.1.1] a hook object and a transport get opened and closed', async () => {
    const opened: SourceOpened[] = [];
    const closed: SourceClosed[] = [];
    const sent: { channel: string; data: object }[] = [];
    mqtts.hook({ opened: (e) => void opened.push(e), closed: (e) => void closed.push(e) });
    mqtts.hook(fakeTransport(sent));
    const db = MqttMemory.create('sensors').configure({ hasProperties: false }).attach();
    await db.connect();
    await settle();
    expect(opened).toHaveLength(1);
    expect(opened[0]).toMatchObject({
      area: 'mqtt',
      tech: 'memory',
      name: 'sensors',
      given: 'options',
      fields: { hasProperties: false },
      omitted: [],
      hasNative: false,
    });
    expect(opened[0]?.sharedWith).toBeUndefined();
    expect(Number.isNaN(Date.parse(opened[0]?.openedAt ?? ''))).toBe(false);
    await db.close();
    await settle();
    expect(closed).toHaveLength(1);
    expect(closed[0]).toMatchObject({ area: 'mqtt', tech: 'memory', name: 'sensors' });
    expect(closed[0]?.openMs).toBeGreaterThanOrEqual(0);
    expect(sent.map((s) => s.channel)).toEqual(['mqtt.opened', 'mqtt.closed']);
    expect(sent[0]?.data).toEqual(opened[0]);
  });

  it('[13.1.2] without a hook nothing is built', async () => {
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
    await settle();
    expect(reads).toBe(0);
    mqtts.hook({});
    await db.connect();
    await settle();
    expect(reads).toBeGreaterThan(0);
  });

  it('[13.1.3] a failing hook does not fail connect or close', async () => {
    mqtts.hook({
      opened: () => {
        throw new Error('sync');
      },
      closed: () => Promise.reject(new Error('down')),
    });
    mqtts.hook({ opened: () => Promise.reject(new Error('down')) });
    const db = MqttMemory.create().configure({}).attach();
    await expect(db.connect()).resolves.toBeUndefined();
    expect(db.isConnected).toBe(true);
    await expect(db.close()).resolves.toBeUndefined();
    await settle();
  });

  it('[13.1.4] $testReset forgets the hooks', async () => {
    const opened: SourceOpened[] = [];
    mqtts.hook({ opened: (e) => void opened.push(e) });
    mqtts.$testReset();
    const db = MqttMemory.create().configure({}).attach();
    await db.connect();
    await settle();
    expect(opened).toHaveLength(0);
  });

  it('[13.1.5] closing a connection that never opened sends nothing', async () => {
    const closed: SourceClosed[] = [];
    mqtts.hook({ closed: (e) => void closed.push(e) });
    const db = MqttMemory.create().configure({}).attach();
    await db.close();
    await settle();
    expect(closed).toHaveLength(0);
  });

  it('[13.1.6] a connection with its own hook sends only to it, not to the area', async () => {
    const own: string[] = [];
    const area: string[] = [];
    mqtts.hook({ opened: (e) => void area.push(e.name) });
    const db = MqttMemory.create('events')
      .configure({})
      .hook({ opened: (e) => void own.push(e.name), closed: (e) => void own.push(`-${e.name}`) })
      .attach();
    await db.connect();
    await db.close();
    await settle();
    expect(own).toEqual(['events', '-events']);
    expect(area).toEqual([]);
  });

  it('[13.1.7] another connection without its own hook still sends to the area', async () => {
    const own: string[] = [];
    const area: string[] = [];
    mqtts.hook({ opened: (e) => void area.push(e.name) });
    const events = MqttMemory.create('events')
      .configure({})
      .hook({ opened: (e) => void own.push(e.name) })
      .attach();
    const reports = MqttMemory.create('reports').configure({}).attach();
    await events.connect();
    await reports.connect();
    await settle();
    expect(own).toEqual(['events']);
    expect(area).toEqual(['reports']);
    await events.close();
    await reports.close();
  });

  it('[13.1.8] an area hook with override takes the events of a connection with its own hook', async () => {
    const own: string[] = [];
    const area: string[] = [];
    const sent: { channel: string; data: object }[] = [];
    mqtts.hook({ opened: (e) => void area.push(e.name) }, { override: true });
    const db = MqttMemory.create('events')
      .configure({})
      .hook({ opened: (e) => void own.push(e.name) })
      .hook(fakeTransport(sent))
      .attach();
    await db.connect();
    await settle();
    expect(area).toEqual(['events']);
    expect(own).toEqual([]);
    expect(sent).toEqual([]);
    await db.close();
  });

  it('[13.1.9] a hook of every data source reaches an MQTT connection', async () => {
    const opened: SourceOpened[] = [];
    sourceHooks.hook({ opened: (e) => void opened.push(e) });
    const db = MqttMemory.create('events').configure({}).attach();
    await db.connect();
    await settle();
    expect(opened).toHaveLength(1);
    expect(opened[0]).toMatchObject({ area: 'mqtt', tech: 'memory', name: 'events' });
    await db.close();
  });

  it('[13.1.10] .hook(...) after .attach() is refused', () => {
    const setup = MqttMemory.create('events').configure({});
    setup.attach();
    expect(() => setup.hook({})).toThrow(/already attached/);
  });
});

describe('[13.2] endpoints', () => {
  it('[13.2.1] a subscriber is declared at subscribe and observed at its first message; a publisher at its first publish', async () => {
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
    await settle();
    expect(declared).toEqual([
      expect.objectContaining({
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
      }),
      expect.objectContaining({
        role: 'reader',
        target: 'alerts/fire',
        isPattern: false,
        group: 'alert-writer',
        mode: 'shared',
        details: { qos: 1 },
        kind: 'declared',
      }),
    ]);
    expect(declared[0]?.group).toBeUndefined();
    expect(observed).toHaveLength(2);
    expect(observed).toEqual(
      expect.arrayContaining([
        expect.objectContaining({
          role: 'reader',
          target: 'devices/+/telemetry',
          kind: 'observed',
        }),
        expect.objectContaining({
          role: 'writer',
          target: 'devices/{deviceId}/telemetry',
          isPattern: true,
          kind: 'observed',
        }),
      ]),
    );
    // The concrete topics, which may name a device, are never reported.
    expect(JSON.stringify([...declared, ...observed])).not.toMatch(/ab12|cd34/);
    await telemetry.stop();
    await alerts.stop();
    await db.close();
  });

  it('[13.2.2] a filter or a template given by its policy: readers outside it are refused, the endpoints carry the policy, never a concrete topic', async () => {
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
    await expect(
      db.subscribe({ filters: closed, handler: () => Promise.resolve() }),
    ).rejects.toThrow(/not among the readers/);
    expect(() => {
      db.declare({ ...closed, target: 'alerts/fire' });
    }).toThrow(/not among the writers/);
    db.declare(commands);
    const subscription = await db.subscribe({
      filters: [telemetry],
      handler: () => Promise.resolve(),
    });
    await db.publish('devices/ab12/telemetry', { data: { t: 21 } });
    await db.publish('devices/ab12/commands', { data: { op: 'on' }, template: commands });
    await db.publish(reboot, { data: {} });
    await db.drain();
    await settle();
    expect(declared).toEqual([
      expect.objectContaining({
        role: 'writer',
        target: 'devices/{deviceId}/commands',
        isPattern: true,
        policy: commands,
      }),
      expect.objectContaining({ role: 'reader', target: 'devices/+/telemetry', policy: telemetry }),
    ]);
    expect(observed).toEqual(
      expect.arrayContaining([
        expect.objectContaining({
          role: 'reader',
          target: 'devices/+/telemetry',
          policy: telemetry,
        }),
        expect.objectContaining({ role: 'writer', target: '(direct)' }),
        expect.objectContaining({
          role: 'writer',
          target: 'devices/{deviceId}/commands',
          policy: commands,
        }),
        expect.objectContaining({ role: 'writer', target: 'fleet/reboot', policy: reboot }),
      ]),
    );
    expect(observed).toHaveLength(4);
    expect(JSON.stringify([...declared, ...observed])).not.toMatch(/ab12/);
    await subscription.stop();
    await db.close();
    messagingPolicyTool.$testReset();
  });

  it('[13.2.3] the stats count what was handled, failed and written, by filter and template', async () => {
    const stats: MessagingEndpointStats[] = [];
    mqtts.hook({ endpointStats: (e) => void stats.push(e) });
    const db = MqttMemory.create('stats').configure({}).attach();
    await db.connect();
    const subscription = await db.subscribe({
      filters: 'devices/+/telemetry',
      handler: (message) => {
        const { t } = message.data as { t: number };
        return t === 3 ? Promise.reject(new Error('broken reading')) : Promise.resolve();
      },
    });
    for (const t of [1, 2, 3]) {
      await db.publish(`devices/ab${String(t)}/telemetry`, {
        data: { t },
        template: 'devices/{deviceId}/telemetry',
      });
    }
    await db.publish('alerts/fire', { data: {} });
    await db.drain();
    await messagingHookTool.$testStats();
    await settle();
    expect(stats).toHaveLength(3);
    expect(stats).toEqual(
      expect.arrayContaining([
        expect.objectContaining({
          role: 'reader',
          target: 'devices/+/telemetry',
          kind: 'stats',
          stats: expect.objectContaining({ done: 2, failed: 1, deadLettered: 0 }) as unknown,
        }),
        expect.objectContaining({
          role: 'writer',
          target: 'devices/{deviceId}/telemetry',
          stats: expect.objectContaining({ done: 3, failed: 0 }) as unknown,
        }),
        expect.objectContaining({
          role: 'writer',
          target: '(direct)',
          stats: expect.objectContaining({ done: 1, failed: 0 }) as unknown,
        }),
      ]),
    );
    expect(stats.every((s) => s.stats.lag === undefined)).toBe(true);
    // The concrete topics, which may name a device, are never reported.
    expect(JSON.stringify(stats)).not.toMatch(/ab1|ab2|ab3|alerts\/fire/);
    await subscription.stop();
    await db.close();
  });
});
