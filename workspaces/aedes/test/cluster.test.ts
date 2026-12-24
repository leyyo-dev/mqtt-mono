import { connect } from 'node:net';
import { Readable } from 'node:stream';
import { afterEach, describe, onTestFinished, test, vi } from 'vitest';
import { strict as assert } from 'node:assert';
import { testMatch } from '@leyyo/core/testing';
import { logger, testResets } from '@leyyo/core';
import { MqttUnavailableError, type MqttBrokerHealth } from '@leyyo/mqtt';
import { AedesProvider, type AedesCluster, type AedesClusterParts } from '@leyyo/mqtt-aedes';
import memoryPersistence from 'aedes-persistence';
import mqemitter from 'mqemitter';

// The types of aedes-persistence name a default export; as CommonJS the module itself is the factory.
const persistence = memoryPersistence as unknown as () => object;

/** An MQTT 3.1.1 CONNECT with a clean session and the client id `ws`. */
const CONNECT = Buffer.from([
  0x10, 14, 0, 4, 0x4d, 0x51, 0x54, 0x54, 4, 2, 0, 60, 0, 2, 0x77, 0x73,
]);

/** A SUBSCRIBE of `state/#` with QoS 1, message id 1. */
const SUBSCRIBE = Buffer.from([0x82, 12, 0, 1, 0, 7, ...Buffer.from('state/#'), 1]);

/** The persistence and the message queue an Aedes runs on; its types leave them out. */
interface Running {
  readonly mq: unknown;
  readonly persistence: unknown;
}

/** A cluster in the memory of the test: what it opened and released, and a start that may fail. */
class MemoryCluster implements AedesCluster {
  opened = 0;
  closed = 0;
  failure: Error | undefined;
  /** Leaves the message queue open when Aedes closes it. */
  isStuck = false;
  last: AedesClusterParts | undefined;
  /** What the store answers its check with; no check without it. */
  health: MqttBrokerHealth | undefined;
  /** Fails every read of the retained messages. */
  isRetainedLost = false;
  /** Whether a pod without the store takes no traffic; left out like a store that does not say. */
  isCritical?: boolean;

  open(): Promise<AedesClusterParts> {
    if (this.failure !== undefined) {
      return Promise.reject(this.failure);
    }
    this.opened += 1;
    const mq = mqemitter({ matchEmptyLevels: true });
    if (this.isStuck) {
      mq.close = () => undefined;
    }
    const store = persistence() as { createRetainedStreamCombi?: unknown };
    if (this.isRetainedLost) {
      store.createRetainedStreamCombi = (): Readable =>
        new Readable({
          objectMode: true,
          read(): void {
            this.destroy(new Error('store away'));
          },
        });
    }
    const health = this.health;
    this.last = {
      persistence: store,
      mq,
      ...(health === undefined ? {} : { check: () => Promise.resolve(health) }),
      close: (): Promise<void> => {
        this.closed += 1;
        return Promise.resolve();
      },
    };
    return Promise.resolve(this.last);
  }
}

afterEach(async () => {
  vi.useRealTimers();
  await testResets.$testRun();
});

describe('a clustered Aedes broker', () => {
  test('[mqtt-t308] with .cluster(...) Aedes is made at each start from what the cluster opens, and the close releases it', async () => {
    const cluster = new MemoryCluster();
    const broker = AedesProvider.create().cluster(cluster).broker({ port: 0 }).attach();
    onTestFinished(() => broker.close());
    assert.equal(cluster.opened, 0);
    assert.throws(() => broker.native, testMatch.error({ code: 'leyyo.mqtt.aedes.not-started' }));
    await broker.listen();
    assert.equal(cluster.opened, 1);
    const first = broker.native;
    assert.equal((first as unknown as Running).mq, cluster.last?.mq);
    assert.equal((first as unknown as Running).persistence, cluster.last?.persistence);
    assert.equal(first.closed, false);
    await broker.close();
    assert.equal(cluster.closed, 1);
    assert.equal(first.closed, true);
    // A second start opens the store again and makes another Aedes.
    await broker.listen();
    assert.equal(cluster.opened, 2);
    assert.notEqual(broker.native, first);
    assert.equal((broker.native as unknown as Running).mq, cluster.last?.mq);
    await broker.close();
    assert.equal(cluster.closed, 2);
  });

  test('[mqtt-t309] a cluster next to a persistence or a message queue of .aedes(...) is refused', () => {
    const cluster = new MemoryCluster();
    assert.throws(
      () =>
        AedesProvider.create('p')
          .aedes({ persistence: persistence() })
          .cluster(cluster)
          .broker({ port: 0 })
          .attach(),
      testMatch.error({ code: 'leyyo.mqtt.aedes.cluster-conflict' }),
    );
    assert.throws(
      () =>
        AedesProvider.create('q')
          .aedes({ mq: mqemitter() })
          .cluster(cluster)
          .broker({ port: 0 })
          .attach(),
      testMatch.error({ code: 'leyyo.mqtt.aedes.cluster-conflict' }),
    );
    // Without a cluster they pass through as before.
    const own = AedesProvider.create('own').aedes({ mq: mqemitter() }).broker({ port: 0 }).attach();
    assert.equal(own.native.closed, true);
  });

  test('[mqtt-t310] a cluster that cannot open fails the start and leaves no listening port', async () => {
    const cluster = new MemoryCluster();
    cluster.failure = new Error('store away');
    const broker = AedesProvider.create().cluster(cluster).broker({ port: 0, wsPort: 0 }).attach();
    onTestFinished(() => broker.close());
    await assert.rejects(broker.listen(), /store away/);
    assert.equal(broker.address, undefined);
    assert.equal(cluster.closed, 0);
    // The store is back: the same broker starts.
    cluster.failure = undefined;
    const address = await broker.listen();
    assert.ok(address.port > 0);
    assert.equal(cluster.opened, 1);
  });

  test('[mqtt-t311] the shared store is released when Aedes does not close in time', async () => {
    const cluster = new MemoryCluster();
    cluster.isStuck = true;
    const broker = AedesProvider.create().cluster(cluster).broker({ port: 0 }).attach();
    await broker.listen();
    const lines = logger.$testCapture();
    vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout'] });
    let isClosed = false;
    const closing = broker.close().then(() => {
      isClosed = true;
    });
    await vi.advanceTimersByTimeAsync(4000);
    assert.equal(isClosed, false);
    assert.equal(cluster.closed, 0);
    await vi.advanceTimersByTimeAsync(1000);
    await closing;
    assert.equal(cluster.closed, 1);
    assert.equal(broker.address, undefined);
    testMatch.same(
      lines.filter((l) => l.level === 'warn').map((l) => l.message),
      ['the MQTT broker released its shared store before Aedes closed'],
    );
  });

  test('[mqtt-t330] the health of a broker fails while it does not listen, and with a cluster it is what the store answers', async () => {
    const plain = AedesProvider.create('plain').broker({ port: 0 }).attach();
    onTestFinished(() => plain.close());
    await assert.rejects(plain.checkHealth(), (e: unknown) => e instanceof MqttUnavailableError);
    await plain.listen();
    assert.equal(await plain.checkHealth(), undefined);
    await testResets.$testRun();
    const cluster = new MemoryCluster();
    const broker = AedesProvider.create().cluster(cluster).broker({ port: 0 }).attach();
    onTestFinished(() => broker.close());
    await assert.rejects(broker.checkHealth(), (e: unknown) => e instanceof MqttUnavailableError);
    // A store without a check is not asked.
    await broker.listen();
    assert.equal(await broker.checkHealth(), undefined);
    await broker.close();
    cluster.health = { status: 'DOWN', details: { store: 'reconnecting' } };
    await broker.listen();
    testMatch.same(await broker.checkHealth(), {
      status: 'DOWN',
      details: { store: 'reconnecting' },
    });
    await broker.close();
    await assert.rejects(broker.checkHealth(), (e: unknown) => e instanceof MqttUnavailableError);
  });

  test('[mqtt-t366] the health of an Aedes broker is critical only with a cluster whose store says so: not on one pod, not with a store that does not say', async () => {
    const plain = AedesProvider.create('plain').broker({ port: 0 }).attach();
    onTestFinished(() => plain.close());
    assert.equal(plain.isHealthCritical, false);
    const clusters: [boolean | undefined, boolean][] = [
      [undefined, false],
      [false, false],
      [true, true],
    ];
    for (const [isCritical, expected] of clusters) {
      await testResets.$testRun();
      const cluster = new MemoryCluster();
      if (isCritical !== undefined) {
        cluster.isCritical = isCritical;
      }
      const broker = AedesProvider.create().cluster(cluster).broker({ port: 0 }).attach();
      onTestFinished(() => broker.close());
      assert.equal(broker.isHealthCritical, expected);
    }
  });

  test('[mqtt-t332] a store that fails the read of the retained messages does not end the process: the subscriber gets its SUBACK and the failure is logged', async () => {
    const cluster = new MemoryCluster();
    cluster.isRetainedLost = true;
    const broker = AedesProvider.create().cluster(cluster).broker({ port: 0 }).attach();
    onTestFinished(() => broker.close());
    const { port } = await broker.listen();
    const lines = logger.$testCapture();
    const socket = connect(port, '127.0.0.1');
    onTestFinished(() => {
      socket.destroy();
    });
    const answers: number[] = [];
    socket.on('data', (data: Buffer) => {
      answers.push(...data);
    });
    socket.write(CONNECT);
    // CONNACK: accepted, no session.
    await vi.waitFor(() => {
      testMatch.same(answers, [0x20, 2, 0, 0]);
    });
    socket.write(SUBSCRIBE);
    // SUBACK of message 1: QoS 1 granted.
    await vi.waitFor(() => {
      testMatch.same(answers.slice(4), [0x90, 3, 0, 1, 1]);
    });
    await vi.waitFor(() => {
      testMatch.same(
        lines.filter((l) => l.level === 'warn').map((l) => l.message),
        ['the MQTT broker could not read the retained messages of a subscription'],
      );
    });
    assert.equal(socket.destroyed, false);
    assert.equal(broker.native.connectedClients, 1);
  });

  test('[mqtt-t378] a message that another one overtook between its number and its delivery reaches a connected subscriber, and the copies of one message for overlapping filters do not', async () => {
    const cluster = new MemoryCluster();
    const broker = AedesProvider.create().cluster(cluster).broker({ port: 0 }).attach();
    onTestFinished(() => broker.close());
    const { port } = await broker.listen();
    const socket = connect(port, '127.0.0.1');
    onTestFinished(() => {
      socket.destroy();
    });
    let answer = '';
    socket.on('data', (data: Buffer) => {
      answer += data.toString('latin1');
    });
    socket.write(CONNECT);
    await vi.waitFor(() => {
      assert.equal(answer.length, 4);
    });
    socket.write(SUBSCRIBE);
    await vi.waitFor(() => {
      assert.equal(answer.length, 9);
    });
    const mq = cluster.last?.mq as { emit(packet: object, done: () => void): void };
    const forward = (brokerId: string, brokerCounter: number, text: string): Promise<void> =>
      new Promise((resolve) => {
        const payload = Buffer.from(text);
        mq.emit(
          { cmd: 'publish', topic: 'state/a', payload, qos: 0, brokerId, brokerCounter },
          resolve,
        );
      });
    // The numbers of a pod come as its publishers finish, not in their order.
    await forward('pod-1', 7, '<seven>');
    await forward('pod-1', 5, '<five>');
    await forward('pod-2', 5, '<other>');
    // Handed over again, below and at the highest number.
    await forward('pod-1', 5, '<five>');
    await forward('pod-1', 7, '<seven>');
    await forward('pod-1', 8, '<eight>');
    await vi.waitFor(() => {
      assert.match(answer, /<eight>/);
    });
    testMatch.same(answer.match(/<\w+>/g), ['<seven>', '<five>', '<other>', '<eight>']);
  });
});
