import { afterEach, describe, onTestFinished, test } from 'vitest';
import { strict as assert } from 'node:assert';
import { logger, testResets } from '@leyyo/core';
import { testMatch } from '@leyyo/core/testing';
import { AedesProvider } from '@leyyo/mqtt-aedes';
import { mqttjs } from '@leyyo/mqtt-js/sdk';

/** The persistence and the message queue of a running Aedes, as far as the tests change them. */
interface Running {
  readonly persistence: {
    delWill(client: { id: string }): Promise<unknown>;
    incomingDelPacket(client: object, packet: object): Promise<unknown>;
  };
  readonly mq: { emit(packet: { topic: string }, done: (e?: unknown) => void): void };
}

/** A listening broker in the memory of the test. */
async function broker(): Promise<AedesProvider> {
  const made = AedesProvider.create().broker({ port: 0, host: '127.0.0.1' }).attach();
  onTestFinished(() => made.close());
  await made.listen();
  return made;
}

/** What Aedes runs on. */
function running(of: AedesProvider): Running {
  return of.native as unknown as Running;
}

/** An MQTT 3.1.1 client of the broker that is not waited for. */
function open(of: AedesProvider, options: mqttjs.IClientOptions): mqttjs.MqttClient {
  const client = mqttjs.connect(`mqtt://127.0.0.1:${String(of.address?.port)}`, {
    protocolVersion: 4,
    reconnectPeriod: 0,
    ...options,
  });
  onTestFinished(() => client.endAsync(true));
  client.on('error', () => undefined);
  return client;
}

/** Resolves when a client tells the event. */
function told(client: mqttjs.MqttClient, event: 'connect' | 'close'): Promise<void> {
  return new Promise((resolve) => {
    client.once(event, () => {
      resolve();
    });
  });
}

/** A connected client. */
async function client(
  of: AedesProvider,
  options: mqttjs.IClientOptions,
): Promise<mqttjs.MqttClient> {
  const made = open(of, options);
  await told(made, 'connect');
  return made;
}

/** Fails the first forward of a message of the topic, as a message queue that lost its server does. */
function failForwardOnce(of: AedesProvider, topic: string): void {
  const { mq } = running(of);
  const emit = mq.emit.bind(mq);
  let isFailed = false;
  mq.emit = (packet, done): void => {
    if (packet.topic === topic && !isFailed) {
      isFailed = true;
      done(new Error('queue away'));
      return;
    }
    emit(packet, done);
  };
}

afterEach(async () => {
  await testResets.$testRun();
});

describe('the sessions of an Aedes broker', () => {
  test('[mqtt-t360] a message published while a persistent session connects again goes out after its CONNACK, and the client is connected', async () => {
    const made = await broker();
    const before = await client(made, { clientId: 'device', clean: false });
    await before.subscribeAsync('commands/device', { qos: 1 });
    await before.endAsync();
    // The connect is held between the restore of the subscriptions and the CONNACK, where a store
    // on a server spends its time.
    const { persistence } = running(made);
    const delWill = persistence.delWill.bind(persistence);
    let release: () => void = () => undefined;
    const held = new Promise<void>((resolve) => {
      release = resolve;
    });
    const restored = new Promise<void>((resolve) => {
      persistence.delWill = async (of): Promise<unknown> => {
        if (of.id === 'device') {
          resolve();
          await held;
        }
        return delWill(of);
      };
    });
    const again = open(made, { clientId: 'device', clean: false });
    const packets: string[] = [];
    again.on('packetreceive', (packet) => packets.push(packet.cmd));
    const texts: string[] = [];
    const got = new Promise<void>((resolve) => {
      again.on('message', (_topic, payload) => {
        texts.push(payload.toString());
        resolve();
      });
    });
    const connected = told(again, 'connect');
    await restored;
    made.native.publish(
      {
        cmd: 'publish',
        topic: 'commands/device',
        payload: Buffer.from('reboot'),
        qos: 1,
        retain: false,
        dup: false,
      },
      () => undefined,
    );
    // Aedes hands a message to a client one turn of the event loop after it took it.
    for (let turn = 0; turn < 5; turn += 1) {
      await new Promise((resolve) => setImmediate(resolve));
    }
    testMatch.same(packets, []);
    release();
    await connected;
    await got;
    assert.equal(packets[0], 'connack');
    assert.equal(texts[0], 'reboot');
  });

  test('[mqtt-t361] a QoS 2 message whose forward failed after it was stored is not answered as a duplicate: sent again in its session, it is delivered once', async () => {
    const made = await broker();
    const reader = await client(made, { clientId: 'reader' });
    await reader.subscribeAsync('line/#', { qos: 2 });
    const texts: string[] = [];
    const got = new Promise<void>((resolve) => {
      reader.on('message', (_topic, payload) => {
        texts.push(payload.toString());
        resolve();
      });
    });
    failForwardOnce(made, 'line/2');
    const writer = await client(made, { clientId: 'writer', clean: false, reconnectPeriod: 50 });
    const answers: string[] = [];
    writer.on('packetreceive', (packet) => answers.push(packet.cmd));
    const gone = told(writer, 'close');
    const sent = writer.publishAsync('line/2', 'q2', { qos: 2 });
    await gone;
    testMatch.same(answers, []);
    // MQTT.js connects again and sends the message of its session again, with its id.
    await sent;
    await got;
    testMatch.same(texts, ['q2']);
    testMatch.same(
      answers.filter((a) => a !== 'connack'),
      ['pubrec', 'pubcomp'],
    );
  });

  test('[mqtt-t362] when the stored QoS 2 message cannot be removed either, the pod remembers it, warns once, and publishes it when it is sent again', async () => {
    const made = await broker();
    const lines = logger.$testCapture();
    const reader = await client(made, { clientId: 'reader' });
    await reader.subscribeAsync('line/#', { qos: 2 });
    const texts: string[] = [];
    const got = new Promise<void>((resolve) => {
      reader.on('message', (_topic, payload) => {
        texts.push(payload.toString());
        resolve();
      });
    });
    failForwardOnce(made, 'line/2');
    const { persistence } = running(made);
    const remove = persistence.incomingDelPacket.bind(persistence);
    let isRefused = false;
    persistence.incomingDelPacket = (of, packet): Promise<unknown> => {
      if (!isRefused) {
        isRefused = true;
        return Promise.reject(new Error('store away'));
      }
      return remove(of, packet);
    };
    const writer = await client(made, { clientId: 'writer', clean: false, reconnectPeriod: 50 });
    await writer.publishAsync('line/2', 'q2', { qos: 2 });
    await got;
    testMatch.same(texts, ['q2']);
    const warned = lines.filter((l) => l.message.startsWith('a QoS 2 message was stored'));
    assert.equal(warned.length, 1);
    // The client id names a device: it is in no line.
    assert.equal(JSON.stringify(warned).includes('writer'), false);
  });
});
