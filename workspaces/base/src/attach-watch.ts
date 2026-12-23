import { testResets } from '@leyyo/core';
import type { MqttBase } from './base.ts';

/**
 * Tells the host of the connections attached after it opened the others (inside a bootstrap hook
 * that runs after it, or while the application runs), so they join the lifecycle too (record-39).
 * Internal to `@leyyo/mqtt`.
 */
export interface MqttAttachWatch {
  /** Sets who is told of every connection attached from now on; the host, once it took its list. */
  watch(listener: (mqtt: MqttBase) => void): void;
  /** Ends the watch; the host at shutdown. */
  unwatch(): void;
  /** Tells the listener of an attached connection; the pool calls it. Nothing without a listener. */
  added(mqtt: MqttBase): void;
}

class MqttAttachWatchImpl implements MqttAttachWatch {
  private _listener: ((mqtt: MqttBase) => void) | undefined;

  watch(listener: (mqtt: MqttBase) => void): void {
    this._listener = listener;
  }

  unwatch(): void {
    this._listener = undefined;
  }

  added(mqtt: MqttBase): void {
    this._listener?.(mqtt);
  }
}

/** The watch of the connections attached after `MqttHost` started. */
export const mqttAttachWatch: MqttAttachWatch = new MqttAttachWatchImpl();

// Back to the start in a test: a host of an earlier test never opens what a later one attaches.
testResets.register('leyyo.mqtt.attach-watch', () => {
  mqttAttachWatch.unwatch();
});
