import {
  container as globalContainer,
  DeveloperError,
  Token,
  type Container,
  stereotypes,
  type HookTransport,
  type HookAddOptions,
  testResets,
  messagingCommandTool,
} from '@leyyo/core';
import { MQTT_DEFAULT_NAME, MqttBase } from './base.ts';
import { mqttHooks, type MqttHook } from './hooks.ts';
import { mqttRelay } from './relay.ts';

declare module '@leyyo/core' {
  interface StereotypeMap {
    mqtt: true;
  }
}

// The registry is global and tests load the package again, so it is defined once.
if (!stereotypes.has('mqtt')) {
  stereotypes.define('mqtt', {
    description: 'A connection to an MQTT server; the driver is its sub-kind',
  });
}

/**
 * An MQTT connection as code of other packages names it (`prv.6.3`): its name in the pool, a DI
 * token whose value is the connection, or the connection itself (what `.attach()` returned).
 */
export type MqttRef = string | Token<MqttBase> | MqttBase;

/** The MQTT connections of the process, by name. */
export interface MqttPool {
  /**
   * The connection of the name (`main` when none is given). In an isolated worker a connection
   * not attached there is a stand-in: its `publish` and `clearRetained` go to the main thread's
   * connection of the name, any other member is `leyyo.mqtt.isolated-not-relayed`.
   * @throws {DeveloperError} `leyyo.mqtt.not-found` when there is none.
   */
  get(name?: string): MqttBase;
  /** The connection of the name, or `undefined`. */
  find(name?: string): MqttBase | undefined;
  /**
   * The connection `ref` names: by its name (`main` when left out, as `get`), by a DI token read
   * from `container` (the global one by default), or the connection itself.
   * @throws {DeveloperError} `leyyo.mqtt.not-found` for a name, `leyyo.mqtt.not-a-connection`
   * for a token or an object that is no MQTT connection, and the errors of `container.get`.
   */
  of(ref?: MqttRef, container?: Container): MqttBase;
  /** Every connection, in the order they were attached. */
  list(): MqttBase[];
  /**
   * Attaches a hook (`docs/hooks.md` of leyyo/common-mono): an `MqttHook`, or a transport whose
   * `send` takes `mqtt.opened` and `mqtt.closed`. Every hook gets every event; secrets of the
   * driver's config go out as digests made with `options.digestKey`, else they are left out.
   * It reaches every connection without hooks of its own (`.hook(...)` of its setup); with
   * `options.override` also those, and their own hooks are skipped then. Only the application
   * attaches.
   * @throws {DeveloperError} `leyyo.core.pool.attach-in-construction`,
   * `leyyo.core.pool.attach-from-package`.
   */
  hook(hook: MqttHook | HookTransport, options?: HookAddOptions): void;
  /** Only for tests: forgets every connection, setup and hook without closing them. */
  $testReset(): void;
  /**
   * Members only leyyo packages use.
   * @internal
   */
  readonly $leyyo: MqttPoolLeyyo;
}

/**
 * The members of `MqttPool` only leyyo packages use: its `$leyyo` view.
 * @internal
 */
interface MqttPoolLeyyo {
  /** Remembers a setup until it is attached. */
  track(setup: object): void;

  /** Forgets a setup that was built outside the pool (`MqttSetup.$leyyo.build()`). */
  untrack(setup: object): void;

  /**
   * Adds an attached connection.
   * @throws {DeveloperError} `leyyo.mqtt.duplicate-name`.
   */
  add(setup: object, connection: MqttBase): void;

  /**
   * Attaches every setup left without `.attach()`, in the order they were created; the host calls
   * it before it opens the connections.
   */
  verify(): void;
}

/** The pool with the methods the package uses itself; not exported from the package. */
class MqttPoolImpl implements MqttPool {
  private _view: MqttPoolLeyyo | undefined;

  /**
   * Members only leyyo packages use.
   * @internal
   */
  get $leyyo(): MqttPoolLeyyo {
    this._view ??= {
      track: (setup) => {
        this._track(setup);
      },
      untrack: (setup) => {
        this._untrack(setup);
      },
      add: (setup, connection) => {
        this._add(setup, connection);
      },
      verify: () => {
        this._verify();
      },
    };
    return this._view;
  }

  private readonly _connections = new Map<string, MqttBase>();
  private readonly _pending = new Set<object>();

  get(name = MQTT_DEFAULT_NAME): MqttBase {
    const found = this._connections.get(name);
    if (found === undefined && mqttRelay.isActive) {
      // An isolated worker opens no connection: a stand-in relays to the main thread's (common-1683).
      return mqttRelay.stubOf(name);
    }
    if (found === undefined) {
      throw new DeveloperError(
        'leyyo.mqtt.not-found',
        `No MQTT connection named "${name}" is attached`,
        {
          name,
          hint: 'The pool holds only attached setups, by name (main without one); they are attached at bootstrap at the latest.',
          fix: `Create the setup under this name, e.g. MqttJs.named('${name}').configure(...), or use a name that is attached ({ mqtt: '...' }); read it after bootstrap.`,
        },
      );
    }
    return found;
  }

  find(name = MQTT_DEFAULT_NAME): MqttBase | undefined {
    return this._connections.get(name);
  }

  of(ref?: MqttRef, container: Container = globalContainer): MqttBase {
    if (ref === undefined || typeof ref === 'string') {
      return this.get(ref);
    }
    const value: unknown = ref instanceof Token ? container.get(ref) : ref;
    if (!(value instanceof MqttBase)) {
      throw new DeveloperError(
        'leyyo.mqtt.not-a-connection',
        'The mqtt option names no MQTT connection of @leyyo/mqtt',
        {
          ...(ref instanceof Token ? { token: ref.toString() } : {}),
          hint: 'The mqtt option takes the name of an attached connection, a DI token whose value is one, or the connection itself.',
          fix: "Pass a connection: { mqtt: 'devices' } by its name, leave it out for main, or a token whose value is an MQTT connection (e.g. MqttJs.named('devices').configure(...).attach()).",
        },
      );
    }
    // `instanceof` gives the class's type parameters as `any`; callers need none of them.
    return value as MqttBase;
  }

  list(): MqttBase[] {
    return [...this._connections.values()];
  }

  hook(hook: MqttHook | HookTransport, options?: HookAddOptions): void {
    mqttHooks.add(hook, options);
  }

  $testReset(): void {
    this._connections.clear();
    this._pending.clear();
    mqttHooks.$testReset();
  }

  /** Remembers a setup until it is attached. */
  private _track(setup: object): void {
    this._pending.add(setup);
  }

  /** Forgets a setup that was built outside the pool (`MqttSetup.$leyyo.build()`). */
  private _untrack(setup: object): void {
    this._pending.delete(setup);
  }

  /**
   * Adds an attached connection.
   * @throws {DeveloperError} `leyyo.mqtt.duplicate-name`.
   */
  private _add(setup: object, connection: MqttBase): void {
    this._pending.delete(setup);
    if (this._connections.has(connection.name)) {
      throw new DeveloperError(
        'leyyo.mqtt.duplicate-name',
        `An MQTT connection named "${connection.name}" is already attached`,
        {
          name: connection.name,
          hint: 'Connections are told apart by their names; a second one with the same name could not be found again.',
          fix: `Create the "${connection.name}" setup once, or give the second one another name: MqttJs.named('other-name').`,
        },
      );
    }
    this._connections.set(connection.name, connection);
    stereotypes.$leyyo.mark(connection, 'mqtt', { sub: connection.tech });
  }

  /**
   * Attaches every setup left without `.attach()`, in the order they were created; the host calls
   * it before it opens the connections.
   */
  private _verify(): void {
    for (const setup of [...this._pending]) {
      (setup as { attach(): unknown }).attach();
    }
  }
}

/** The MQTT connections of the process: `mqtts.get('main')`. */
export const mqtts: MqttPool = new MqttPoolImpl();

// The subscribers of every connection take the pause and resume of the hub, when
// HUB_MESSAGING_COMMANDS (of `@leyyo/app-hub`) names `mqtt` (leyyo/common-mono `docs/hooks.md`, section 7.4).
messagingCommandTool.register('mqtt', {
  pause: async (command) => {
    await Promise.all(mqtts.list().map((m) => m.$leyyo.pauseReaders(command)));
  },
  resume: async (command) => {
    await Promise.all(mqtts.list().map((m) => m.$leyyo.resumeReaders(command)));
  },
});

// Back to the start in a test: testResets.$testRun() of @leyyo/core.
testResets.register('leyyo.mqtt.mqtts', () => {
  mqtts.$testReset();
});
