import { afterEach, describe, expect, it } from 'vitest';
import {
  asl,
  container,
  DeveloperError,
  Field,
  Input,
  logger,
  messaging,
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
  @Field('text')
  action!: string;
}

const got: { data: unknown; message: MqttMessage; correlationId: string | undefined }[] = [];
const seen: Record<string, unknown>[] = [];
const kinds: (string | undefined)[] = [];

@MqttSubscriber()
class TelemetrySubscriber {
  @OnTopic('devices/+/telemetry')
  @Input(Telemetry)
  received(data: Telemetry, ctx: HandlerContext): Promise<void> {
    got.push({ data, message: ctx.get(MQTT_MESSAGE), correlationId: asl.correlationId });
    kinds.push(asl.kind);
    return Promise.resolve();
  }

  @OnTopic(['alerts/#'], { qos: 0, format: 'text' })
  alert(data: unknown, ctx: HandlerContext): Promise<void> {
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

describe('[7.1] subscriber', () => {
  it('[7.1.1] handles a message with its input, message and correlation id', async () => {
    const mqtt = await open();
    await mqttSubscribers.mount({ subscribers: [TelemetrySubscriber] });
    await asl.run(
      'test',
      () => mqtt.publish('devices/d1/telemetry', { data: { temperature: 21.5 } }),
      { correlationId: 'c-1' },
    );
    await mqtt.drain();
    expect(got).toHaveLength(1);
    expect(got[0]?.data).toBeInstanceOf(Telemetry);
    expect(got[0]?.message).toMatchObject({
      topic: 'devices/d1/telemetry',
      filter: 'devices/+/telemetry',
    });
    expect(got[0]?.correlationId).toBe('c-1');
  });

  it('[7.1.2] one subscription per method, with its options', async () => {
    const mqtt = await open();
    await mqttSubscribers.mount({ subscribers: [TelemetrySubscriber] });
    expect(mqttSubscribers.list().map((s) => s.filters)).toEqual([
      ['devices/+/telemetry'],
      ['alerts/#'],
    ]);
    await mqtt.publish('alerts/fire/floor-2', { data: 'smoke', format: 'text' });
    await mqtt.drain();
    expect(seen).toEqual([
      {
        data: 'smoke',
        destination: 'alerts/#',
        topic: 'alerts/fire/floor-2',
        inContext: false,
        inHandler: 'alerts/fire/floor-2',
      },
    ]);
  });

  it('[7.1.3] data that does not pass its input is logged and dropped', async () => {
    const mqtt = await open();
    const lines = logger.$testCapture();
    await mqttSubscribers.mount({ subscribers: [TelemetrySubscriber] });
    await mqtt.publish('devices/d1/telemetry', { data: { temperature: 'hot' } });
    await mqtt.drain();
    expect(got).toHaveLength(0);
    expect(lines.map((l) => l.message)).toContain('an MQTT message could not be handled');
  });

  it('[7.1.4] a subscriber class is an `mqtt-subscriber` and is injectable', () => {
    expect(stereotypes.of(TelemetrySubscriber)?.kind).toBe('mqtt-subscriber');
    expect(container.get(TelemetrySubscriber)).toBeInstanceOf(TelemetrySubscriber);
  });

  it('[7.1.5] a missing connection stops the mount', async () => {
    await open();
    await expect(mqttSubscribers.mount({ subscribers: [ElsewhereSubscriber] })).rejects.toThrow(
      DeveloperError,
    );
  });

  it('[7.1.6] a filter handled by two methods of a class stops the mount', async () => {
    await open();
    await expect(mqttSubscribers.mount({ subscribers: [TwiceSubscriber] })).rejects.toThrow(
      expect.objectContaining({ code: 'leyyo.mqtt.duplicate-filter' }),
    );
  });

  it('[7.1.7] a bad filter is refused where it is written', () => {
    expect(() => {
      @MqttSubscriber()
      class BadSubscriber {
        @OnTopic('devices/#/x')
        received(): Promise<void> {
          return Promise.resolve();
        }
      }
      return BadSubscriber;
    }).toThrow(expect.objectContaining({ code: 'leyyo.mqtt.invalid-filter' }));
  });

  it("[7.1.8] a decorated subscriber runs in an `mqtt` call, so its writes are a caller's", async () => {
    const mqtt = await open();
    await mqttSubscribers.mount({ subscribers: [TelemetrySubscriber] });
    await mqtt.publish('devices/d1/telemetry', { data: { temperature: 21 } });
    await mqtt.drain();
    expect(kinds).toEqual(['mqtt']);
  });
});

describe('[7.2] publisher', () => {
  it('[7.2.1] publishes its data to the filled topic, with the QoS, version and headers', async () => {
    const mqtt = await open();
    await container
      .get(CommandPublisher)
      .send({ action: 'reboot' }, { params: { deviceId: 'AB12' }, headers: { tenant: 't-1' } });
    const [sent] = mqtt.native.published.get('devices/AB12/commands') ?? [];
    expect(JSON.parse(sent?.payload.toString() ?? '')).toEqual({ action: 'reboot' });
    expect(sent?.qos).toBe(2);
    expect(sent?.headers['data-version']).toBe('2');
    expect(sent?.headers['tenant']).toBe('t-1');
  });

  it('[7.2.2] data that does not pass its input is not sent', async () => {
    const mqtt = await open();
    await expect(
      container
        .get(CommandPublisher)
        .send({} as unknown as Command, { params: { deviceId: 'AB12' } }),
    ).rejects.toThrow(ValidationError);
    expect(mqtt.native.published.size).toBe(0);
  });

  it('[7.2.3] a missing param of the topic is a developer error', async () => {
    await open();
    await expect(container.get(CommandPublisher).send({ action: 'reboot' }, {})).rejects.toThrow(
      expect.objectContaining({ code: 'leyyo.mqtt.missing-param' }),
    );
  });

  it('[7.2.4] a publisher class is an `mqtt-publisher`', () => {
    expect(stereotypes.of(CommandPublisher)?.kind).toBe('mqtt-publisher');
  });

  it('[7.2.5] a @PublishTopic method outside a publisher throws', () => {
    expect(() => publishedTopic()).toThrow(DeveloperError);
  });
});
