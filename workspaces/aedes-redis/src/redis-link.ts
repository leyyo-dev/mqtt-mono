import type { Redis } from '@leyyo/cache-ioredis/sdk';
import { logger } from '@leyyo/core';
import { MqttUnavailableError } from '@leyyo/mqtt';

/** The three connections of a clustered broker. */
export interface RedisLinkClients {
  readonly store: Redis;
  readonly publish: Redis;
  readonly subscribe: Redis;
}

const log = logger.named('leyyo.mqtt.AedesRedis');

/**
 * The three Redis connections of a clustered broker as one link: the pod takes a message only
 * while all three are ready and the subscribing one has its subscriptions in Redis again. They
 * come back one by one after an outage, and a pod that worked with a part of them lost QoS 2
 * messages it had acknowledged (mqtt-358, 2026-12-23):
 * - the store back before the publishing connection: Aedes stored the message, could not publish
 *   it, closed the client, and answered the message sent again as a duplicate;
 * - both back before the subscribing connection had subscribed again: the publish reached a Redis
 *   in which the pod itself was not subscribed, so its own subscribers never got it.
 * While the link is down a command of the store and a publish fail at once, as they do while their
 * own connection is away. The link is up again when the subscribing connection answered a `PING`
 * sent after its `ready`: Redis answers a connection in order, so the subscriptions ioredis sent
 * again at `ready` are in place by then.
 */
export class RedisLink {
  private readonly _clients: readonly Redis[];
  private readonly _subscribe: Redis;
  private readonly _unavailable: Record<string, unknown>;
  private _isLinked = true;
  /** Raised at every loss, so an answer to a `PING` sent before it does not open the link. */
  private _losses = 0;

  /**
   * The link of three connections that are ready.
   * @param clients The three connections.
   * @param unavailable The params of the 503 a refused command fails with.
   */
  constructor(clients: RedisLinkClients, unavailable: Record<string, unknown>) {
    this._clients = [clients.store, clients.publish, clients.subscribe];
    this._subscribe = clients.subscribe;
    this._unavailable = unavailable;
    this._clients.forEach((client) => {
      client.on('close', () => {
        this._losses += 1;
        this._isLinked = false;
      });
      client.on('ready', () => {
        // ioredis subscribes again right after it tells `ready`; the `PING` goes after that.
        setImmediate(() => {
          void this._probe();
        });
      });
    });
    this._guard(clients.store);
    this._guard(clients.publish);
  }

  /** Whether the pod takes messages: all three connections are ready and subscribed again. */
  get isUp(): boolean {
    return this._isLinked && this._areReady();
  }

  private _areReady(): boolean {
    return this._clients.every((c) => c.status === 'ready');
  }

  /** Asks the subscribing connection until it answers or a connection is lost again. */
  private async _probe(): Promise<void> {
    const losses = this._losses;
    while (!this._isLinked && losses === this._losses && this._areReady()) {
      try {
        await this._subscribe.ping();
      } catch {
        // Not answered within the command timeout, or lost meanwhile (then the loop ends).
        await new Promise((resolve) => setImmediate(resolve));
        continue;
      }
      if (losses === this._losses && this._areReady()) {
        this._isLinked = true;
        log.info('the Redis connections of the MQTT broker are all back; it takes messages again');
      }
      return;
    }
  }

  /**
   * Makes a connection refuse its commands while the link is down. A connection that is not ready
   * itself is left to ioredis, which refuses the command (no offline queue) and sends its own
   * commands of a connect. `PING` passes: the health check asks each connection.
   */
  private _guard(client: Redis): void {
    const send = client.sendCommand.bind(client);
    client.sendCommand = (command, stream): unknown => {
      if (client.status === 'ready' && !this.isUp && command.name !== 'ping') {
        command.reject(new MqttUnavailableError({ ...this._unavailable, op: command.name }));
        return command.promise;
      }
      return send(command, stream);
    };
  }
}
