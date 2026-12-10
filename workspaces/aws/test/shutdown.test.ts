import { strict as assert } from 'node:assert';
import { afterEach, test, vi } from 'vitest';
import { MqttUnavailableError, mqtts } from '@leyyo/mqtt';
import { MqttAws } from '@leyyo/mqtt-aws';

const sdk = vi.hoisted(() => ({ silent: false, starts: 0, releases: 0 }));

vi.mock('aws-crt', async () => {
  const { EventEmitter } = await import('node:events');
  class Mqtt5Client extends EventEmitter {
    start(): void {
      sdk.starts++;
      if (!sdk.silent) {
        this.emit('connectionSuccess', { settings: {}, connack: { sessionPresent: false } });
      }
    }
    readonly stop = vi.fn();
    readonly close = vi.fn(() => {
      sdk.releases++;
    });
  }
  return { mqtt5: { Mqtt5Client, ConnectReasonCode: {} }, iot: {} };
});

afterEach(() => {
  mqtts.$testReset();
  sdk.silent = false;
  sdk.starts = 0;
  sdk.releases = 0;
});

async function connected(): Promise<MqttAws> {
  const mqtt = MqttAws.create().configure({ endpoint: 'localhost', auth: 'none' }).attach();
  await mqtt.connect();
  return mqtt;
}

test('[mqtt-t259] shutdown releases AWS CRT when stopped never arrives', async () => {
  const mqtt = await connected();
  const client = mqtt.native;
  const stop = vi.spyOn(client, 'stop');
  const release = vi.spyOn(client, 'close');
  await mqtt.close(40);
  assert.equal(stop.mock.calls.length, 1);
  assert.equal(release.mock.calls.length, 1);
  assert.equal(client.listenerCount('stopped'), 0);
  client.emit('stopped', {});
  client.emit('connectionSuccess', { settings: {}, connack: { sessionPresent: false } });
  assert.equal(mqtt.isConnected, false);
  assert.equal(release.mock.calls.length, 1);
});

test('[mqtt-t260] shutdown releases AWS CRT after a graceful stop', async () => {
  const mqtt = await connected();
  const client = mqtt.native;
  const release = vi.spyOn(client, 'close');
  vi.spyOn(client, 'stop').mockImplementation(() => {
    assert.equal(release.mock.calls.length, 0);
    client.emit('stopped', {});
  });
  await mqtt.close(1000);
  assert.equal(release.mock.calls.length, 1);
  assert.equal(client.listenerCount('stopped'), 0);
});

test('[mqtt-t261] shutdown releases AWS CRT when stop throws', async () => {
  const mqtt = await connected();
  const client = mqtt.native;
  const release = vi.spyOn(client, 'close');
  const failure = new Error('native stop failed');
  vi.spyOn(client, 'stop').mockImplementation(() => {
    throw failure;
  });
  await assert.rejects(mqtt.close(1000), failure);
  assert.equal(release.mock.calls.length, 1);
  assert.equal(client.listenerCount('stopped'), 0);
});

test('[mqtt-t263] shutdown releases AWS CRT during initial connect', async () => {
  sdk.silent = true;
  const mqtt = MqttAws.create()
    .configure({ endpoint: 'localhost', auth: 'none', callTimeoutMs: 0 })
    .attach();
  const connecting = mqtt.connect().catch((e: unknown) => e);
  await vi.waitFor(() => {
    assert.equal(sdk.starts, 1);
  });
  await mqtt.close(80);
  assert.equal(sdk.releases, 1);
  assert.ok((await connecting) instanceof MqttUnavailableError);
  assert.equal(mqtt.isConnected, false);
});

test('[mqtt-t271] a close of AWS CRT without a signal waits for stopped, with no time limit of its own', async () => {
  const mqtt = MqttAws.create()
    .configure({ endpoint: 'localhost', auth: 'none', callTimeoutMs: 0 })
    .attach();
  await mqtt.connect();
  const client = mqtt.native;
  const release = vi.spyOn(client, 'close');
  const timeout = vi.spyOn(AbortSignal, 'timeout');
  let isClosed = false;
  const closing = (mqtt as unknown as { disconnect(signal?: AbortSignal): Promise<void> })
    .disconnect()
    .then(() => {
      isClosed = true;
    });
  await vi.waitFor(() => {
    assert.equal(client.listenerCount('stopped'), 1);
  });
  assert.equal(isClosed, false);
  client.emit('stopped', {});
  await closing;
  assert.equal(release.mock.calls.length, 1);
  assert.equal(timeout.mock.calls.length, 0);
  timeout.mockRestore();
});
