// A memory MQTT connection that can fail to open, for the tests of this package.
import {
  MqttAuthenticationError,
  MqttUnavailableError,
  type MqttErrorClass,
  MqttQuotaError,
  MqttSetup,
  MqttTimeoutError,
  type MqttWireFilter,
  type MqttWireOutgoing,
} from '@leyyo/mqtt';
import { MqttMemory, type MqttMemoryOptions } from '@leyyo/mqtt/testing';

/**
 * A memory MQTT connection whose open fails while `failOpen` is set, and whose pings, publishes
 * and subscribes fail while `isDropped` is set, like a broker cut off after it opened.
 */
export class FlakyMqtt extends MqttMemory {
  failOpen: Error | undefined;
  isDropped = false;
  /** The error its subscribes fail with while set (another than `isDropped`'s). */
  failSubscribe: Error | undefined;
  /** Holds the next open until it settles, so first operations surely meet while it opens. */
  openGate: Promise<void> | undefined;

  /** The setup of a flaky connection. */
  static flaky(name?: string): MqttSetup<FlakyMqtt, MqttMemoryOptions> {
    return new MqttSetup<FlakyMqtt, MqttMemoryOptions>(
      name,
      (settings, n, _library, hooks) => new FlakyMqtt(n, settings, hooks),
      undefined,
    );
  }

  protected override async open(): Promise<void> {
    if (this.failOpen !== undefined) {
      throw this.failOpen;
    }
    const gate = this.openGate;
    this.openGate = undefined;
    await gate;
    return super.open();
  }

  protected override sendPing(): Promise<void> {
    return this.isDropped ? this._dropped('ping') : super.sendPing();
  }

  protected override send(topic: string, message: MqttWireOutgoing): Promise<void> {
    return this.isDropped ? this._dropped('publish') : super.send(topic, message);
  }

  protected override subscribeWire(filters: readonly MqttWireFilter[], id: number): Promise<void> {
    if (this.failSubscribe !== undefined) {
      return Promise.reject(this.failSubscribe);
    }
    return this.isDropped ? this._dropped('subscribe') : super.subscribeWire(filters, id);
  }

  /** What a driver does after a reconnect into a new session: subscribes every subscriber again. */
  newSession(): Promise<void> {
    return this.resubscribe();
  }

  private _dropped(op: string): Promise<never> {
    return Promise.reject(
      new MqttUnavailableError({ connection: this.name, driver: this.tech, op }),
    );
  }
}

/**
 * A memory MQTT connection whose publishes and pings fail with `failSend`, mapped by `code`; its
 * opens, sends, subscribes and pings may also wait for a gate.
 */
export class RefusingMqtt extends MqttMemory {
  failSend: Error | undefined;
  /** When set, an open waits for it. */
  openGate: Promise<void> | undefined;
  /** When set, a send waits for it. */
  sendGate: Promise<void> | undefined;
  /** When set, a subscribe waits for it. */
  subscribeGate: Promise<void> | undefined;
  /** When set, a ping waits for it. */
  pingGate: Promise<void> | undefined;
  /** When set, closing the connection waits for it (the connection counts as closed meanwhile). */
  closeGate: Promise<void> | undefined;
  /** The filters unsubscribed, in order. */
  readonly unsubscribed: string[] = [];

  /** The setup of a refusing connection. */
  static refusing(name?: string): MqttSetup<RefusingMqtt, MqttMemoryOptions> {
    return new MqttSetup<RefusingMqtt, MqttMemoryOptions>(
      name,
      (settings, n, _library, hooks) => new RefusingMqtt(n, settings, hooks),
      undefined,
    );
  }

  /** Opens begun, counted before they wait for `openGate`. */
  opensBegun = 0;

  protected override async open(): Promise<void> {
    this.opensBegun++;
    await this.openGate;
    await super.open();
  }

  /** The signals of the closes of the connection, in order. */
  readonly closeSignals: (AbortSignal | undefined)[] = [];

  /** Forgets the connection at once, as a driver does, then waits for `closeGate`. */
  protected override async disconnect(signal?: AbortSignal): Promise<void> {
    this.closeSignals.push(signal);
    await super.disconnect();
    await this.closeGate;
  }

  protected override async send(topic: string, message: MqttWireOutgoing): Promise<void> {
    await this.sendGate;
    if (this.failSend !== undefined) {
      throw this.failSend;
    }
    await super.send(topic, message);
  }

  protected override async subscribeWire(
    filters: readonly MqttWireFilter[],
    id: number,
  ): Promise<void> {
    await this.subscribeGate;
    await super.subscribeWire(filters, id);
  }

  protected override async unsubscribeWire(filters: readonly MqttWireFilter[]): Promise<void> {
    this.unsubscribed.push(...filters.map((f) => f.filter));
    await super.unsubscribeWire(filters);
  }

  protected override async sendPing(): Promise<void> {
    await this.pingGate;
    if (this.failSend !== undefined) {
      throw this.failSend;
    }
    await super.sendPing();
  }

  protected override errorClassOf(e: unknown): MqttErrorClass | undefined {
    const code = (e as { code?: unknown }).code;
    return code === 'quota'
      ? MqttQuotaError
      : code === 'timeout'
        ? MqttTimeoutError
        : code === 'auth'
          ? MqttAuthenticationError
          : undefined;
  }
}
