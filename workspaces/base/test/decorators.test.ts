import { afterEach, describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
import { testMatch } from '@leyyo/core/testing';
import {
  asl,
  container,
  DeveloperError,
  Field,
  Input,
  logger,
  messaging,
  Output,
  stereotypes,
  ValidationError,
  type HandlerContext,
} from '@leyyo/core';
import {
  MQTT_MESSAGE,
  mqttCall,
  MqttPublisher,
  mqtts,
  MqttSubscriber,
  mqttSubscribers,
  OnTopic,
  PublishTopic,
  publishedTopic,
  type MqttMessage,
  type PublishTopicOptions,
} from '@leyyo/mqtt';
import { MqttMemory } from '@leyyo/mqtt/testing';

class Telemetry {
  @Field('number')
  temperature!: number;
}

class Command {
  @Field('leyyo.core.PlainText')
  action!: string;
}

const got: { data: unknown; message: MqttMessage; correlationId: string | undefined }[] = [];
const seen: Record<string, unknown>[] = [];
const kinds: (string | undefined)[] = [];

@MqttSubscriber()
class TelemetrySubscriber {
  @OnTopic('devices/+/telemetry')
  @Input(Telemetry)
  @Output('undefined')
  received(data: Telemetry, ctx: HandlerContext): Promise<void> {
    got.push({ data, message: ctx.get(MQTT_MESSAGE), correlationId: asl.correlationId });
    kinds.push(asl.kind);
    return Promise.resolve();
  }

  @OnTopic(['alerts/#'], { qos: 0, format: 'text' })
  @Input('leyyo.core.PlainText')
  @Output('undefined')
  alert(data: string, ctx: HandlerContext): Promise<void> {
    seen.push({
      data,
      destination: messaging.destination,
      topic: mqttCall.topic,
      inContext: asl.find(MQTT_MESSAGE) !== undefined,
      inHandler: ctx.find(MQTT_MESSAGE)?.topic,
    });
    return Promise.resolve();
  }
}

@MqttSubscriber({ mqtt: 'other' })
class ElsewhereSubscriber {
  @OnTopic('devices/+/telemetry')
  received(): Promise<void> {
    return Promise.resolve();
  }
}

@MqttSubscriber()
class TwiceSubscriber {
  @OnTopic('devices/+/telemetry')
  one(): Promise<void> {
    return Promise.resolve();
  }

  @OnTopic('devices/+/telemetry')
  two(): Promise<void> {
    return Promise.resolve();
  }
}

@MqttPublisher()
class CommandPublisher {
  @PublishTopic('devices/{deviceId}/commands', { qos: 2, dataVersion: 2 })
  @Input(Command)
  send(data: Command, options: PublishTopicOptions): Promise<void> {
    return publishedTopic(data, options);
  }
}

/** A connected memory MQTT connection named `main`. */
async function open(): Promise<MqttMemory> {
  const mqtt = MqttMemory.create().configure({}).attach();
  await mqtt.connect();
  return mqtt;
}

afterEach(async () => {
  await mqttSubscribers.stop();
  mqttSubscribers.$testReset();
  mqtts.$testReset();
  logger.$testReset();
  got.length = 0;
  kinds.length = 0;
  seen.length = 0;
});

describe('subscriber', () => {
  test('[mqtt-t76] handles a message with its input, message and correlation id', async () => {
    const mqtt = await open();
    await mqttSubscribers.mount({ subscribers: [TelemetrySubscriber] });
    await asl.run(
      'test',
      () => mqtt.publish('devices/d1/telemetry', { data: { temperature: 21.5 } }),
      { correlationId: 'c-1' },
    );
    await mqtt.drain();
    assert.equal(got.length, 1);
    assert.ok(got[0]?.data instanceof Telemetry);
    testMatch.like(got[0].message, {
      topic: 'devices/d1/telemetry',
      filter: 'devices/+/telemetry',
    });
    assert.equal(got[0].correlationId, 'c-1');
  });

  test('[mqtt-t77] one subscription per method, with its options', async () => {
    const mqtt = await open();
    await mqttSubscribers.mount({ subscribers: [TelemetrySubscriber] });
    testMatch.same(
      mqttSubscribers.list().map((s) => s.filters),
      [['devices/+/telemetry'], ['alerts/#']],
    );
    await mqtt.publish('alerts/fire/floor-2', { data: 'smoke', format: 'text' });
    await mqtt.drain();
    testMatch.same(seen, [
      {
        data: 'smoke',
        destination: 'alerts/#',
        topic: 'alerts/fire/floor-2',
        inContext: false,
        inHandler: 'alerts/fire/floor-2',
      },
    ]);
  });

  test('[mqtt-t78] data that does not pass its input is logged and dropped', async () => {
    const mqtt = await open();
    const lines = logger.$testCapture();
    await mqttSubscribers.mount({ subscribers: [TelemetrySubscriber] });
    await mqtt.publish('devices/d1/telemetry', { data: { temperature: 'hot' } });
    await mqtt.drain();
    assert.equal(got.length, 0);
    assert.ok(lines.map((l) => l.message).includes('an MQTT message could not be handled'));
  });

  test('[mqtt-t79] a subscriber class is an `mqtt-subscriber` and is injectable', () => {
    assert.equal(stereotypes.of(TelemetrySubscriber)?.kind, 'mqtt-subscriber');
    assert.ok(container.get(TelemetrySubscriber) instanceof TelemetrySubscriber);
  });

  test('[mqtt-t80] a missing connection stops the mount', async () => {
    await open();
    await assert.rejects(
      mqttSubscribers.mount({ subscribers: [ElsewhereSubscriber] }),
      DeveloperError,
    );
  });

  test('[mqtt-t81] a filter handled by two methods of a class stops the mount', async () => {
    await open();
    await assert.rejects(
      mqttSubscribers.mount({ subscribers: [TwiceSubscriber] }),
      testMatch.error({ code: 'leyyo.mqtt.duplicate-filter' }),
    );
  });

  test('[mqtt-t82] a bad filter is refused where it is written', () => {
    assert.throws(
      () => {
        @MqttSubscriber()
        class BadSubscriber {
          @OnTopic('devices/#/x')
          received(): Promise<void> {
            return Promise.resolve();
          }
        }
        return BadSubscriber;
      },
      testMatch.error({ code: 'leyyo.mqtt.invalid-filter' }),
    );
  });

  test("[mqtt-t83] a decorated subscriber runs in an `mqtt` call, so its writes are a caller's", async () => {
    const mqtt = await open();
    await mqttSubscribers.mount({ subscribers: [TelemetrySubscriber] });
    await mqtt.publish('devices/d1/telemetry', { data: { temperature: 21 } });
    await mqtt.drain();
    testMatch.same(kinds, ['mqtt']);
  });
});

describe('publisher', () => {
  test('[mqtt-t84] publishes its data to the filled topic, with the QoS, version and headers', async () => {
    const mqtt = await open();
    await container
      .get(CommandPublisher)
      .send({ action: 'reboot' }, { params: { deviceId: 'AB12' }, headers: { tenant: 't-1' } });
    const [sent] = mqtt.native.published.get('devices/AB12/commands') ?? [];
    testMatch.same(JSON.parse(sent?.payload.toString() ?? ''), { action: 'reboot' });
    assert.equal(sent?.qos, 2);
    assert.equal(sent.headers['data-version'], '2');
    assert.equal(sent.headers['tenant'], 't-1');
  });

  test('[mqtt-t85] data that does not pass its input is not sent', async () => {
    const mqtt = await open();
    await assert.rejects(
      container
        .get(CommandPublisher)
        .send({} as unknown as Command, { params: { deviceId: 'AB12' } }),
      ValidationError,
    );
    assert.equal(mqtt.native.published.size, 0);
  });

  test('[mqtt-t86] a missing param of the topic is a developer error', async () => {
    await open();
    await assert.rejects(
      container.get(CommandPublisher).send({ action: 'reboot' }, {}),
      testMatch.error({ code: 'leyyo.mqtt.missing-param' }),
    );
  });

  test('[mqtt-t87] a publisher class is an `mqtt-publisher`', () => {
    assert.equal(stereotypes.of(CommandPublisher)?.kind, 'mqtt-publisher');
  });

  test('[mqtt-t88] a @PublishTopic method outside a publisher throws', () => {
    assert.throws(() => publishedTopic(), DeveloperError);
  });
});
