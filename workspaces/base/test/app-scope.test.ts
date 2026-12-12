import { afterEach, describe, onTestFinished, test } from 'vitest';
import { strict as assert } from 'node:assert';
import { testMatch, testTool } from '@leyyo/core/testing';
import { Injectable, OnVerify, type AnyClass } from '@leyyo/core';
import {
  MqttHost,
  MqttPublisher,
  mqtts,
  MqttSubscriber,
  mqttSubscribers,
  OnTopic,
  PublishTopic,
  publishedTopic,
  type PublishTopicOptions,
} from '@leyyo/mqtt';
import { MqttMemory } from '@leyyo/mqtt/testing';

const heard: string[] = [];

@MqttSubscriber()
class FirstSubscriber {
  @OnTopic('scopes/first')
  seen(): Promise<void> {
    heard.push('first');
    return Promise.resolve();
  }
}

@MqttSubscriber()
class SecondSubscriber {
  @OnTopic('scopes/first')
  seen(): Promise<void> {
    heard.push('second');
    return Promise.resolve();
  }
}

// Loaded by the test file, but part of no application: its connection is never attached.
@MqttSubscriber({ mqtt: 'elsewhere' })
class StraySubscriber {
  @OnTopic('scopes/stray')
  seen(): Promise<void> {
    heard.push('stray');
    return Promise.resolve();
  }
}

@MqttPublisher({ mqtt: 'elsewhere' })
class StrayPublisher {
  @PublishTopic('scopes/stray')
  send(data: unknown, options: PublishTopicOptions): Promise<void> {
    return publishedTopic(data, options);
  }
}

afterEach(async () => {
  await mqttSubscribers.stop();
  mqttSubscribers.$testReset();
  mqtts.$testReset();
  heard.length = 0;
});

/** Starts an application that sees only `classes`, on a fresh memory connection. */
async function start(...classes: AnyClass[]) {
  const mqtt = MqttMemory.create().configure({}).attach();
  const lifecycle = testTool.lifecycle([MqttHost, ...classes]);
  onTestFinished(async () => {
    await lifecycle.stop();
  });
  await lifecycle.start();
  return { mqtt, lifecycle };
}

describe('handlers of the application', () => {
  test('[mqtt-t69] subscribers and publishers loaded but not in the application are never started', async () => {
    assert.ok(StraySubscriber.name !== '' && StrayPublisher.name !== '');
    await start(FirstSubscriber);
    testMatch.same(
      mqttSubscribers.list().map((s) => s.filters),
      [['scopes/first']],
    );
  });

  test('[mqtt-t70] two applications in one process do not share their subscribers', async () => {
    const first = await start(FirstSubscriber);
    await first.mqtt.publish('scopes/first', { data: {} });
    await testTool.until(() => heard.length === 1);
    await first.lifecycle.stop();
    await mqttSubscribers.stop();
    mqtts.$testReset();

    const second = await start(SecondSubscriber);
    await second.mqtt.publish('scopes/first', { data: {} });
    await testTool.until(() => heard.length === 2);
    await testTool.settle(20);
    testMatch.same(heard, ['first', 'second']);
  });

  test('[mqtt-t273] a start that fails its checks never takes a message: the subscribers subscribe in @OnServe', async () => {
    MqttMemory.create().configure({ eager: true }).attach();
    let subscribedAtVerify = -1;
    @Injectable()
    class FailingVerification {
      @OnVerify()
      verify(): void {
        subscribedAtVerify = mqttSubscribers.list().length;
        throw new Error('injected verification failure');
      }
    }
    await assert.rejects(
      testTool.lifecycle([MqttHost, FirstSubscriber, FailingVerification]).start(),
    );
    assert.equal(subscribedAtVerify, 0);
    testMatch.same(heard, []);
  });
});
