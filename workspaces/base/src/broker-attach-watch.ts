import { testResets } from '@leyyo/core';
import type { MqttBrokerProvider } from './broker.ts';

/**
 * Tells the broker host of a broker attached after its bootstrap hook (inside a bootstrap hook
 * that runs after it, or while the application runs), so it listens and is checked too
 * (record-39), and lets the connections wait for its listen. Internal to `@leyyo/mqtt`.
 */
export interface MqttBrokerAttachWatch {
  /** Sets who is told of a broker attached from now on; the broker host, at its bootstrap hook. */
  watch(listener: (broker: MqttBrokerProvider) => void): void;
  /** Ends the watch and forgets the listen noted; the broker host at shutdown. */
  unwatch(): void;
  /** Tells the listener of an attached broker; the area calls it. Nothing without a listener. */
  added(broker: MqttBrokerProvider): void;
  /** Notes the listen of a broker attached late, until it ended; the broker host. */
  listening(listen: Promise<unknown>): void;
  /**
   * The listen of a late broker that has not ended yet, resolved when it ends, failed or not;
   * `undefined` without one. A connection waits for it before it opens, and the shutdown before
   * it closes the broker.
   */
  pending(): Promise<void> | undefined;
}

class MqttBrokerAttachWatchImpl implements MqttBrokerAttachWatch {
  private _listener: ((broker: MqttBrokerProvider) => void) | undefined;
  private _pending: Promise<void> | undefined;

  watch(listener: (broker: MqttBrokerProvider) => void): void {
    this._listener = listener;
  }

  unwatch(): void {
    this._listener = undefined;
    this._pending = undefined;
  }

  added(broker: MqttBrokerProvider): void {
    this._listener?.(broker);
  }

  listening(listen: Promise<unknown>): void {
    const pending: Promise<void> = listen.then(
      () => undefined,
      () => undefined,
    );
    this._pending = pending;
    void pending.then(() => {
      if (this._pending === pending) {
        this._pending = undefined;
      }
    });
  }

  pending(): Promise<void> | undefined {
    return this._pending;
  }
}

/** The watch of a broker attached after `MqttBrokerHost` started. */
export const mqttBrokerAttachWatch: MqttBrokerAttachWatch = new MqttBrokerAttachWatchImpl();

// Back to the start in a test: a host of an earlier test never starts what a later one attaches.
testResets.register('leyyo.mqtt.broker-attach-watch', () => {
  mqttBrokerAttachWatch.unwatch();
});
