import {
  closing,
  type Connection,
  connections,
  containerOf,
  healthChecks,
  Injectable,
  lazyRef,
  OnBootstrap,
  OnShutdown,
  provider,
  tasks,
} from '@leyyo/core';
import type { MqttBase } from './base.ts';
import { MqttUnavailableError } from './errors/mqtt-unavailable.error.ts';
import { MqttBrokerProvider } from './broker.ts';
import { mqtts } from './pool.ts';
import { mqttPublishers } from './publisher.ts';
import { mqttSubscribers } from './subscriber.ts';

// The pool with the methods the package uses itself.

/**
 * Puts the broker of the process, when one is attached, into the lifecycle: it listens at
 * bootstrap, before the connections open, and closes at shutdown, after them. Joins the
 * application when the package is imported; never call it yourself.
 */
@Injectable()
export class MqttBrokerHost {
  /** Starts listening. */
  @OnBootstrap()
  async start(): Promise<void> {
    await provider.find(MqttBrokerProvider)?.listen();
  }

  /** Disconnects the clients and stops listening. */
  @OnShutdown({ after: [lazyRef(() => MqttHost)] })
  async stop(): Promise<void> {
    await provider.find(MqttBrokerProvider)?.close();
  }
}

/**
 * Puts the MQTT connections into the lifecycle: they open at bootstrap, once the broker of the
 * process listens, and close at shutdown. Every connection gets a non-critical health check,
 * `mqtt-<name>`, through `healthChecks` of `@leyyo/core`, and `mqttMetrics` measures the messages;
 * both reach the endpoints once the application plugs a health and metrics package into the core.
 * Joins the application when the package is imported; never call it yourself.
 */
@Injectable()
export class MqttHost {
  /**
   * Opens every attached connection, registers their health checks, declares the publishers, then
   * subscribes the subscribers. A required connection that fails stops the start; an optional one
   * (`.optional()`) is tried again in the background, and its subscribers subscribe once it is
   * back. In a task of `leyyo run` the subscribers are not mounted (`tasks.isTask`): the
   * connections open and the publishers are declared, so the task may publish, but nothing takes
   * messages.
   * @throws {DeveloperError} the checks of `mqttPublishers.declare` and `mqttSubscribers.mount`.
   */
  @OnBootstrap({ after: [MqttBrokerHost] })
  async connect(): Promise<void> {
    mqtts.$leyyo.verify();
    await Promise.all(
      mqtts.list().map((m) =>
        connections.open({
          area: 'mqtt',
          name: m.name,
          open: () => m.connect(),
          probe: () => this._probe(m),
          unavailable: () => new MqttUnavailableError({ mqtt: m.name, op: 'down' }),
        }),
      ),
    );
    this._registerChecks();
    // The handlers of the application this host runs in, not every class of the process.
    const container = containerOf(this);
    mqttPublishers.declare(container);
    if (!tasks.isTask) {
      await mqttSubscribers.mount({ container });
    }
  }

  /**
   * Closes every connection, then forgets the subscribers; one that fails to close keeps no other
   * open. The connections close first, without unsubscribing: a persistent session (`clean:
   * false`) keeps its subscriptions on the server and the messages queued for them while the
   * service is away. Each close still waits for the messages its subscribers are handling.
   */
  @OnShutdown()
  async close(): Promise<void> {
    connections.stop('mqtt');
    // One failed close never stops the others, and it is logged, never swallowed.
    await Promise.all(
      mqtts
        .list()
        .map((c) => closing.quietly(() => c.close(), { area: 'mqtt', connection: c.name })),
    );
    await mqttSubscribers.stop();
  }

  /** A non-critical health check per connection, once per process. */
  private _registerChecks(): void {
    for (const connection of mqtts.list()) {
      const name = `mqtt-${connection.name}`;
      if (!healthChecks.has(name)) {
        healthChecks.register({
          name,
          critical: false,
          ...this._connectionOf(connection.name),
          check: () => connection.ping(),
        });
      }
    }
  }

  /**
   * Tells whether a connection known to be down is back; once it is, the subscribers that waited
   * for it subscribe (not in a task of `leyyo run`).
   */
  private async _probe(mqtt: MqttBase): Promise<void> {
    await connections.probe(mqtt);
    // Up before the subscribers subscribe, or their calls would fail at once again.
    connections.find('mqtt', mqtt.name)?.report();
    if (!tasks.isTask) {
      await mqttSubscribers.mountWaiting(mqtt.name);
    }
  }

  /** The state of a connection for its health check, once it was opened. */
  private _connectionOf(name: string): { connection?: Connection } {
    const connection = connections.find('mqtt', name);
    return connection === undefined ? {} : { connection };
  }
}
