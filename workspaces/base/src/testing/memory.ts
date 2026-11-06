import {
  Mqtt,
  MqttSetup,
  mqttTopic,
  type MqttSetupOptions,
  type MqttWireFilter,
  type MqttWireIncoming,
  type MqttWireOutgoing,
} from '@leyyo/mqtt';

/** What `MemoryMqtt` keeps: every published message and the retained ones, by topic with the prefix. */
export interface MemoryMqttState {
  readonly published: Map<string, MqttWireOutgoing[]>;
  readonly retained: Map<string, MqttWireOutgoing>;
}

/** Options of `.memory(...)`. */
export interface MemoryMqttOptions {
  /** Whether it acts as MQTT 5, with user properties; true by default. */
  readonly hasProperties?: boolean;
}

/** Options a memory setup collects. */
export interface MemoryMqttSetupOptions extends MqttSetupOptions {
  readonly memory?: MemoryMqttOptions;
}

/** The setup of `MemoryMqtt`: `.memory(...)`, `.mqtt(...)`, `.attach()`. */
export class MemoryMqttSetup extends MqttSetup<MemoryMqtt, MemoryMqttSetupOptions> {
  /** Options of the memory server. */
  memory(options: MemoryMqttOptions): this {
    return this.set('memory', options);
  }
}

/** The filter without its `$share/<group>/` part. */
function plain(filter: string): string {
  return filter.startsWith('$share/') ? filter.split('/').slice(2).join('/') : filter;
}

/**
 * An MQTT server in the process's memory, for tests of code that publishes or subscribes:
 * `MemoryMqtt.create().attach()`. It keeps retained messages like a server; as MQTT 5 it names the
 * subscriptions a message matched. `native` keeps every published message for assertions.
 */
export class MemoryMqtt extends Mqtt<MemoryMqttState> {
  private readonly _state: MemoryMqttState = { published: new Map(), retained: new Map() };
  /** The subscription identifier of each subscribed filter. */
  private readonly _filters = new Map<string, number>();
  private readonly _hasProperties: boolean;
  private _isConnected = false;

  /** The setup of a memory MQTT connection. */
  static create(name?: string): MemoryMqttSetup {
    return new MemoryMqttSetup(name, (o, n) => new MemoryMqtt(n, o));
  }

  protected constructor(name: string | undefined, options: Readonly<MemoryMqttSetupOptions> = {}) {
    super('memory', name, options.mqtt);
    this._hasProperties = options.memory?.hasProperties ?? true;
  }

  /** The published and retained messages. */
  get native(): MemoryMqttState {
    return this._state;
  }

  /** Whether the connection is open. */
  get isConnected(): boolean {
    return this._isConnected;
  }

  /** Whether it acts as MQTT 5. */
  get hasProperties(): boolean {
    return this._hasProperties;
  }

  /** Opens the connection. */
  connect(): Promise<void> {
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
      if (message.payload.length === 0) {
        this._state.retained.delete(topic);
        return Promise.resolve();
      }
      this._state.retained.set(topic, message);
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
      // As MQTT 5: one copy naming every subscription it matched.
      ...(this._hasProperties ? { subscriptionIds: ids } : {}),
    };
  }
}
