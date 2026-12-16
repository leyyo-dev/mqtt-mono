import { afterEach, describe, test, vi } from 'vitest';
import { strict as assert } from 'node:assert';
import { testMatch } from '@leyyo/core/testing';
import { config, connections, Input, Output, testResets, type HookSet } from '@leyyo/core';
import {
  MqttHost,
  mqtts,
  MqttSetup,
  MqttSubscriber,
  mqttSubscribers,
  MqttUnavailableError,
  OnTopic,
  type MqttHook,
  type MqttSettings,
} from '@leyyo/mqtt';
import { mqttTesting, type MqttMemoryOptions } from '@leyyo/mqtt/testing';
import { FlakyMqtt } from './fixtures/flaky.ts';

/**
 * A memory connection that acts as a server keeping a persistent session: the messages queued
 * for the session go out as soon as the connection opens, before any SUBSCRIBE of this process,
 * and a reopen subscribes the subscribers again after them, as a driver does with a new client.
 */
class SessionMqtt extends FlakyMqtt {
  static session(name: string): MqttSetup<SessionMqtt, MqttMemoryOptions> {
    return new MqttSetup<SessionMqtt, MqttMemoryOptions>(
      name,
      (settings, n, _library, hooks) => new SessionMqtt(n, settings, hooks),
      undefined,
    );
  }

  /** The messages the server keeps for the session, sent on the next open. */
  readonly queued: { readonly topic: string; readonly data: unknown }[] = [];
  /** The topics of the messages acknowledged, in order. */
  readonly acked: string[] = [];
  private _hasOpened = false;

  protected constructor(
    name: string,
    settings: MqttSettings<MqttMemoryOptions, MqttMemoryOptions>,
    hooks: HookSet<MqttHook> | undefined,
  ) {
    super(name, settings, hooks);
  }

  /** The connection is lost, as when the server goes away; the client reconnects later. */
  async lose(): Promise<void> {
    await this.disconnect();
  }

  protected override async open(): Promise<void> {
    await super.open();
    for (const { topic, data } of this.queued.splice(0)) {
      void this.receive({
        topic,
        payload: Buffer.from(JSON.stringify(data)),
        qos: 1,
        isRetained: false,
        isDuplicate: false,
        headers: {},
      }).then(() => {
        this.acked.push(topic);
      });
    }
    if (this._hasOpened) {
      await this.resubscribe();
    }
    this._hasOpened = true;
  }
}

const got: unknown[] = [];

/** Two filters, so two subscriptions: the second subscribed only after the first returned. */
@MqttSubscriber({ mqtt: 'session' })
export class SessionSubscriber {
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
  vi.useRealTimers();
  got.length = 0;
  await mqttSubscribers.stop();
  connections.$testReset();
  mqttSubscribers.$testReset();
  mqtts.$testReset();
  config.$testReset();
  await testResets.$testRun();
});

describe('a persistent session', () => {
  test('[mqtt-t230] the messages queued for every filter, sent as the connection opens, reach their handlers before they are acknowledged', async () => {
    mqttTesting.loadConfig();
    const mqtt = SessionMqtt.session('session').configure({ hasProperties: false }).attach();
    mqtt.queued.push(
      { topic: 'alerts/fire', data: 1 },
      { topic: 'devices/d-1/telemetry', data: 2 },
      { topic: 'devices/d-2/telemetry', data: 3 },
    );
    const host = new MqttHost();
    await host.connect();
    await host.serve();
    await mqtt.drain();
    // The acknowledgement follows the handler by a few microtasks.
    await new Promise((resolve) => setImmediate(resolve));
    testMatch.same(got, [
      ['fire', 1],
      ['telemetry', 2],
      ['telemetry', 3],
    ]);
    testMatch.same(mqtt.acked, ['alerts/fire', 'devices/d-1/telemetry', 'devices/d-2/telemetry']);
    assert.equal(mqttSubscribers.list().length, 2);
    await host.close();
  });

  test('[mqtt-t231] after a reconnect the queued messages reach their handlers before the subscribers subscribe again', async () => {
    mqttTesting.loadConfig();
    const mqtt = SessionMqtt.session('session').configure({ hasProperties: false }).attach();
    const host = new MqttHost();
    await host.connect();
    await host.serve();
    await mqtt.lose();
    mqtt.queued.push(
      { topic: 'devices/d-1/telemetry', data: 4 },
      { topic: 'alerts/fire', data: 5 },
    );
    await mqtt.connect();
    await mqtt.drain();
    testMatch.same(got, [
      ['telemetry', 4],
      ['fire', 5],
    ]);
    // Subscribed again on the new client: a message published now reaches them too.
    await mqtt.publish('alerts/fire', { data: 6 });
    await mqtt.drain();
    testMatch.same(got.at(-1), ['fire', 6]);
    await host.close();
  });

  test('[mqtt-t232] an optional connection that comes back hands its queued messages to the subscribers that waited for it', async () => {
    vi.useFakeTimers();
    mqttTesting.loadConfig();
    const mqtt = SessionMqtt.session('session')
      .configure({ hasProperties: false })
      .optional()
      .attach();
    mqtt.failOpen = new MqttUnavailableError({ connection: 'session', op: 'connect' });
    const host = new MqttHost();
    await host.connect();
    await host.serve();
    assert.equal(mqttSubscribers.list().length, 0);
    mqtt.queued.push(
      { topic: 'devices/d-1/telemetry', data: 7 },
      { topic: 'alerts/fire', data: 8 },
    );
    mqtt.failOpen = undefined;
    await vi.advanceTimersByTimeAsync(1000);
    assert.equal(connections.find('mqtt', 'session')?.isUp, true);
    await mqtt.drain();
    testMatch.same(got, [
      ['telemetry', 7],
      ['fire', 8],
    ]);
    testMatch.same(mqtt.acked, ['devices/d-1/telemetry', 'alerts/fire']);
    assert.equal(mqttSubscribers.list().length, 2);
    await host.close();
  });
});
