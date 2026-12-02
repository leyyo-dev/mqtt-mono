import { afterEach, describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
import { testMatch } from '@leyyo/core/testing';
import { config, connections, testResets } from '@leyyo/core';
import {
  mqtts,
  MqttSetup,
  type MqttMessage,
  type MqttSubscription,
  type MqttWireFilter,
} from '@leyyo/mqtt';
import { MqttMemory, type MqttMemoryOptions } from '@leyyo/mqtt/testing';

/**
 * A memory connection that records the subscription identifier of every filter it subscribes, and
 * takes a message with the identifiers a server would give it (a persistent session's queue).
 */
class IdMqtt extends MqttMemory {
  static ids(name: string): MqttSetup<IdMqtt, MqttMemoryOptions> {
    return new MqttSetup<IdMqtt, MqttMemoryOptions>(
      name,
      (settings, n, _library, hooks) => new IdMqtt(n, settings, hooks),
      undefined,
    );
  }

  /** The subscription identifier of each filter subscribed. */
  readonly ids = new Map<string, number>();

  /** Takes a message as the server sends it, naming the given subscription identifiers. */
  inject(topic: string, data: unknown, subscriptionIds: readonly number[]): Promise<void> {
    return this.receive({
      topic,
      payload: Buffer.from(JSON.stringify(data)),
      qos: 1,
      isRetained: false,
      isDuplicate: false,
      headers: {},
      subscriptionIds,
    });
  }

  protected override subscribeWire(filters: readonly MqttWireFilter[], id: number): Promise<void> {
    filters.forEach((f) => this.ids.set(f.filter, id));
    return super.subscribeWire(filters, id);
  }
}

const got: unknown[] = [];

/** Subscribes the filters one after the other, each recording what it got. */
async function subscribeAll(mqtt: IdMqtt, filters: readonly string[]): Promise<MqttSubscription[]> {
  const subscriptions: MqttSubscription[] = [];
  for (const filter of filters) {
    subscriptions.push(
      await mqtt.subscribe({
        filters: [filter],
        handler: (message: MqttMessage) => {
          got.push([filter, message.data]);
          return Promise.resolve();
        },
      }),
    );
  }
  return subscriptions;
}

afterEach(async () => {
  got.length = 0;
  connections.$testReset();
  mqtts.$testReset();
  config.$testReset();
  await testResets.$testRun();
});

describe('subscription identifiers', () => {
  test('[mqtt-t238] stay the same across a deploy that reorders the subscribers and adds one', async () => {
    const before = IdMqtt.ids('before').configure({}).attach();
    await before.connect();
    await subscribeAll(before, ['alerts/fire', 'devices/+/telemetry']);
    // The next deploy: a new subscriber first, the others in the other order.
    const after = IdMqtt.ids('after').configure({}).attach();
    await after.connect();
    await subscribeAll(after, ['logs/#', 'devices/+/telemetry', 'alerts/fire']);
    assert.equal(after.ids.get('alerts/fire'), before.ids.get('alerts/fire'));
    assert.equal(after.ids.get('devices/+/telemetry'), before.ids.get('devices/+/telemetry'));
    const ids = [...after.ids.values()];
    assert.equal(new Set(ids).size, 3);
    ids.forEach((id) => {
      assert.ok(Number.isInteger(id) && id >= 1 && id <= 268_435_455, String(id));
    });
    await before.close();
    await after.close();
  });

  test('[mqtt-t239] a message whose identifier names no subscriber goes to every subscriber whose filter matches', async () => {
    const mqtt = IdMqtt.ids('unknown').configure({}).attach();
    await mqtt.connect();
    await subscribeAll(mqtt, ['alerts/#', 'alerts/fire']);
    const fire = mqtt.ids.get('alerts/fire') ?? 0;
    // A known identifier: that subscriber only.
    await mqtt.inject('alerts/fire', 1, [fire]);
    // An identifier of an earlier deploy: matched by the filters, never acknowledged unhandled.
    await mqtt.inject('alerts/fire', 2, [fire === 1 ? 2 : fire - 1]);
    testMatch.same(
      [...got].sort((a, b) => JSON.stringify(a).localeCompare(JSON.stringify(b))),
      [
        ['alerts/#', 2],
        ['alerts/fire', 1],
        ['alerts/fire', 2],
      ],
    );
    await mqtt.close();
  });

  test('[mqtt-t240] filters whose hashes collide get distinct identifiers, and a message of the swapped one still goes by its filter', async () => {
    // 'c/13608' and 'c/69451' hash to the same identifier: the second takes the next one.
    const mqtt = IdMqtt.ids('collision').configure({}).attach();
    await mqtt.connect();
    await subscribeAll(mqtt, ['c/13608', 'c/69451']);
    const first = mqtt.ids.get('c/13608') ?? 0;
    assert.equal(mqtt.ids.get('c/69451'), first + 1);
    // A deploy that subscribed them in the other order queued 'c/69451' under the first id.
    await mqtt.inject('c/69451', 3, [first]);
    testMatch.same(got, [['c/69451', 3]]);
    await mqtt.close();
  });
});
