import { afterEach, describe, onTestFinished, test, vi } from 'vitest';
import { strict as assert } from 'node:assert';
import { testMatch } from '@leyyo/core/testing';
import { logger, testResets } from '@leyyo/core';
import { AedesProvider, type AedesCluster, type AedesClusterParts } from '@leyyo/mqtt-aedes';
import memoryPersistence from 'aedes-persistence';
import mqemitter from 'mqemitter';

// The types of aedes-persistence name a default export; as CommonJS the module itself is the factory.
const persistence = memoryPersistence as unknown as () => object;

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

  open(): Promise<AedesClusterParts> {
    if (this.failure !== undefined) {
      return Promise.reject(this.failure);
    }
    this.opened += 1;
    const mq = mqemitter({ matchEmptyLevels: true });
    if (this.isStuck) {
      mq.close = () => undefined;
    }
    this.last = {
      persistence: persistence(),
      mq,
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
});
