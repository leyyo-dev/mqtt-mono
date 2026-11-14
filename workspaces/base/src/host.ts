import {
  connections,
  Injectable,
  lazyRef,
  type Connection,
  OnBootstrap,
  OnShutdown,
  packageGuard,
  provider,
  tasks,
} from '@leyyo/core';
import type { MqttBase } from './base.ts';
import { MqttUnavailableError } from './errors/mqtt-unavailable.error.ts';
import { MqttBrokerProvider } from './broker.ts';
import { mqttMetrics } from './metrics.ts';
import { mqtts, type MqttPoolImpl } from './pool.ts';
import { mqttPublishers } from './publisher.ts';
import { mqttSubscribers } from './subscriber.ts';

// The pool with the methods the package uses itself.
const mqttPool = mqtts as MqttPoolImpl;

// Names of the health checks registered so far; a check is registered once per process.
const checked = new Set<string>();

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
 * process listens, and close at shutdown. When the application has imported `@leyyo/app-infra`,
 * every connection gets a non-critical health check, `mqtt-<name>`, and `mqttMetrics` measures the
 * messages. Joins the application when
 * the package is imported; never call it yourself.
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
    mqttPool.verify();
    await Promise.all(
      mqttPool.list().map((m) =>
        connections.open({
          area: 'mqtt',
          name: m.name,
          open: () => m.connect(),
          probe: () => this._probe(m),
          unavailable: () => new MqttUnavailableError({ mqtt: m.name, op: 'down' }),
        }),
      ),
    );
    await this._attachInfra();
    mqttPublishers.declare();
    if (!tasks.isTask) {
      await mqttSubscribers.mount();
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
    await Promise.allSettled(mqttPool.list().map((c) => c.close()));
    await mqttSubscribers.stop();
  }

  /**
   * A check per connection and the metrics of `mqttMetrics`, when the application has imported
   * `@leyyo/app-infra`; it is never loaded from here, so an application without it gets no infra endpoints.
   */
  private async _attachInfra(): Promise<void> {
    if (!packageGuard.has('@leyyo/app-infra')) {
      return;
    }
    const infra = await import('@leyyo/app-infra');
    mqttMetrics.attach(infra.metrics);
    for (const connection of mqttPool.list()) {
      const name = `mqtt-${connection.name}`;
      if (!checked.has(name)) {
        infra.health.register({
          name,
          critical: false,
          ...this._connectionOf(connection.name),
          check: () => connection.ping(),
        });
        checked.add(name);
      }
    }
  }

  /**
   * Tells whether a connection known to be down is back; once it is, the subscribers that waited
   * for it subscribe (not in a task of `leyyo run`).
   */
  private async _probe(mqtt: MqttBase): Promise<void> {
    await (mqtt.isConnected ? mqtt.ping() : mqtt.connect());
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
