import {
  container as globalContainer,
  DataSourcePoolImpl,
  DeveloperError,
  Token,
  type Container,
  type DataSourceClass,
  type DataSourcePool,
  stereotypes,
  messagingCommandTool,
  messagingHookTool,
  type MessagingEndpointInput,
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

/**
 * The MQTT connections of the process, by name (the pool of `@leyyo/core`). In an isolated worker
 * `get(name)` of a connection not attached there is a stand-in: its `publish` and `clearRetained`
 * go to the main thread's connection of the name, any other member is
 * `leyyo.mqtt.isolated-not-relayed`. On the main thread `get` throws `leyyo.mqtt.not-found` when
 * there is none. `hook(...)` takes an `MqttHook` or a transport of `mqtt.opened` and
 * `mqtt.closed`. A read attaches the setups left without `.attach()` first.
 */
export interface MqttPool extends DataSourcePool<MqttBase, MqttHook> {
  /**
   * The connection `ref` names: by its name (`main` when left out, as `get`), by a DI token read
   * from `container` (the global one by default), or the connection itself.
   * @throws {DeveloperError} `leyyo.mqtt.not-found` for a name, `leyyo.mqtt.not-a-connection`
   * for a token or an object that is no MQTT connection, and the errors of `container.get`.
   */
  of(ref?: MqttRef, container?: Container): MqttBase;
  /**
   * The name of the connection `ref` names, without reading the pool for a name: `main` when left
   * out, the name as it is (attached or not), or the name of the connection of a token or of the
   * connection itself, as `of`. The subscribers and publishers of a connection that is not
   * attached yet are kept by it (record-39).
   * @throws {DeveloperError} `leyyo.mqtt.not-a-connection`, and the errors of `container.get`.
   */
  nameOf(ref?: MqttRef, container?: Container): string;
}

/** The pool with `of` and the stand-ins of an isolated worker; not exported from the package. */
class MqttPoolImpl extends DataSourcePoolImpl<MqttBase, MqttHook> implements MqttPool {
  constructor() {
    super({
      hooks: mqttHooks,
      resetKey: 'leyyo.mqtt.mqtts',
      onAdd: (connection) => {
        stereotypes.$leyyo.mark(connection, 'mqtt', { sub: connection.tech });
      },
      errors: {
        notFound: (name) =>
          new DeveloperError(
            'leyyo.mqtt.not-found',
            `No MQTT connection named "${name}" is attached`,
            {
              name,
              hint: 'The pool holds only attached setups, by name (main without one); they are attached at bootstrap at the latest.',
              fix: `Create the setup under this name, e.g. MqttJs.named('${name}').configure(...), or use a name that is attached ({ mqtt: '...' }); read it after bootstrap.`,
            },
          ),
        duplicateName: (connection) =>
          new DeveloperError(
            'leyyo.mqtt.duplicate-name',
            `An MQTT connection named "${connection.name}" is already attached`,
            {
              name: connection.name,
              hint: 'Connections are told apart by their names; a second one with the same name could not be found again.',
              fix: `Create the "${connection.name}" setup once, or give the second one another name: MqttJs.named('other-name').`,
            },
          ),
      },
    });
  }

  override get(name?: string): MqttBase;
  override get<C extends MqttBase>(cls: DataSourceClass<C>, name?: string): C;
  override get<C extends MqttBase>(
    clsOrName?: string | DataSourceClass<C>,
    name?: string,
  ): MqttBase | C {
    if (typeof clsOrName !== 'string' && clsOrName !== undefined) {
      return super.get(clsOrName, name);
    }
    const given = clsOrName ?? MQTT_DEFAULT_NAME;
    if (mqttRelay.isActive && super.find(given) === undefined) {
      // An isolated worker opens no connection: a stand-in relays to the main thread's (common-1683).
      return mqttRelay.stubOf(given);
    }
    return super.get(given);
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

  /**
   * The endpoints of the attached connections, for a hook attached after they were declared
   * (`messagingHookTool.registerSource`); it attaches no setup left without `.attach()`.
   */
  endpoints(): MessagingEndpointInput[] {
    return this.$leyyo.attached().flatMap((m) => m.$leyyo.endpoints());
  }

  nameOf(ref?: MqttRef, container: Container = globalContainer): string {
    return ref === undefined || typeof ref === 'string'
      ? (ref ?? MQTT_DEFAULT_NAME)
      : this.of(ref, container).name;
  }
}

const mqttPool = new MqttPoolImpl();

/** The MQTT connections of the process: `mqtts.get('main')`. */
export const mqtts: MqttPool = mqttPool;

// A hook attached after the subscribers started and the publishers were declared reads them again
// from the connections, which keep them anyway; without a hook nothing is read (leyyo/common-mono
// `docs/hooks.md`, section 7.1).
messagingHookTool.registerSource(mqttHooks, () => mqttPool.endpoints());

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
