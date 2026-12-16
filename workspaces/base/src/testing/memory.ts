import { DeveloperError, type HookSet } from '@leyyo/core';
import {
  MqttBase,
  MqttSetup,
  mqttTopic,
  type MqttOptions,
  type MqttSettings,
  type MqttWireFilter,
  type MqttWireIncoming,
  type MqttWireOutgoing,
  type MqttHook,
} from '@leyyo/mqtt';

/** What `MqttMemory` keeps: every published message and the retained ones, by topic with the prefix. */
export interface MqttMemoryState {
  readonly published: Map<string, MqttWireOutgoing[]>;
  readonly retained: Map<string, MqttWireOutgoing>;
}

/** The options of a memory MQTT connection: the topic prefix and whether it acts as MQTT 5. */
export interface MqttMemoryOptions extends MqttOptions {
  /** Whether it acts as MQTT 5, with user properties; true by default. */
  readonly hasProperties?: boolean | undefined;
}

/** The filter without its `$share/<group>/` part. */
function plain(filter: string): string {
  return filter.startsWith('$share/') ? filter.split('/').slice(2).join('/') : filter;
}

/**
 * An MQTT server in the process's memory, for tests of code that publishes or subscribes:
 * `MqttMemory.create().configure({}).attach()`. It keeps retained messages like a server; as
 * MQTT 5 it names the subscriptions a message matched. `native` keeps every published message for
 * assertions. It has no config: `.configure(...)` takes only options.
 */
export class MqttMemory extends MqttBase<MqttMemoryState, MqttMemoryOptions> {
  /** Opens at start unless `eager: false` (or the area's `_EAGER` key) says otherwise. */
  static override defaultEager = true;

  private readonly _state: MqttMemoryState = { published: new Map(), retained: new Map() };
  /** The subscription identifier of each subscribed filter. */
  private readonly _filters = new Map<string, number>();
  private _isConnected = false;

  /** The setup of a memory MQTT connection. */
  static create(name?: string): MqttSetup<MqttMemory, MqttMemoryOptions> {
    return new MqttSetup<MqttMemory, MqttMemoryOptions>(
      name,
      (settings, n, _library, hooks) => new MqttMemory(n, settings, hooks),
      undefined,
    );
  }

  protected constructor(
    name: string,
    settings: MqttSettings<MqttMemoryOptions, MqttMemoryOptions>,
    hooks: HookSet<MqttHook> | undefined,
  ) {
    super('memory', name, settings, undefined, hooks);
  }

  /**
   * The published and retained messages.
   * @throws {DeveloperError} `leyyo.mqtt.not-open` while the connection is not open.
   */
  get native(): MqttMemoryState {
    if (!this._isConnected) {
      throw new DeveloperError(
        'leyyo.mqtt.not-open',
        `The memory state of MQTT ${this.name} exists once it is connected`,
        {
          connection: this.name,
          driver: this.tech,
          hint: 'A memory connection opens at bootstrap unless it says eager: false (or MQTT_EAGER=false), else on its first publish; it closes at shutdown.',
          fix: `Await mqtts.get('${this.name}').connect() before reading .native, read it after a publish, or leave the memory connection eager.`,
        },
      );
    }
    return this._state;
  }

  /** Whether the connection is open. */
  get isConnected(): boolean {
    return this._isConnected;
  }

  /** Whether it acts as MQTT 5. */
  get hasProperties(): boolean {
    return this.resolved().hasProperties ?? true;
  }

  protected open(): Promise<void> {
    this._isConnected = true;
    return Promise.resolve();
  }

  protected disconnect(): Promise<void> {
    this._isConnected = false;
    this._filters.clear();
    return Promise.resolve();
  }

  protected sendPing(): Promise<void> {
    return Promise.resolve();
  }

  protected send(topic: string, message: MqttWireOutgoing): Promise<void> {
    const list = this._state.published.get(topic) ?? [];
    list.push(message);
    this._state.published.set(topic, list);
    if (message.retain) {
      // An empty retained message clears the kept one and still goes to the subscribers (the spec).
      if (message.payload.length === 0) {
        this._state.retained.delete(topic);
      } else {
        this._state.retained.set(topic, message);
      }
    }
    // Not awaited, as on a server: a handler that publishes again never waits for itself.
    const ids = this._idsFor(topic);
    if (ids.length > 0) {
      void this.receive(this._incoming(topic, message, false, ids));
    }
    return Promise.resolve();
  }

  protected subscribeWire(filters: readonly MqttWireFilter[], id: number): Promise<void> {
    filters.forEach((f) => this._filters.set(f.filter, id));
    for (const [topic, message] of this._state.retained) {
      if (filters.some((f) => mqttTopic.matches(plain(f.filter), topic))) {
        // A retained message goes to the new subscription only.
        void this.receive(this._incoming(topic, message, true, [id]));
      }
    }
    return Promise.resolve();
  }

  protected unsubscribeWire(filters: readonly MqttWireFilter[]): Promise<void> {
    filters.forEach((f) => this._filters.delete(f.filter));
    return Promise.resolve();
  }

  /** The identifiers of the subscriptions whose filters match the topic. */
  private _idsFor(topic: string): number[] {
    const ids = [...this._filters]
      .filter(([filter]) => mqttTopic.matches(plain(filter), topic))
      .map(([, id]) => id);
    return [...new Set(ids)];
  }

  private _incoming(
    topic: string,
    message: MqttWireOutgoing,
    isRetained: boolean,
    ids: readonly number[],
  ): MqttWireIncoming {
    return {
      topic,
      payload: message.payload,
      qos: message.qos,
      isRetained,
      isDuplicate: false,
      headers: message.headers,
      // MQTT 3.1.1 carries no content type.
      ...(this.hasProperties ? { contentType: message.contentType } : {}),
      // As MQTT 5: one copy naming every subscription it matched.
      ...(this.hasProperties ? { subscriptionIds: ids } : {}),
    };
  }
}
