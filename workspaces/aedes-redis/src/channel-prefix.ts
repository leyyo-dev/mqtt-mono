import type { Redis } from '@leyyo/cache-ioredis/sdk';

/** What mqemitter-redis calls on its two connections. */
type Listener = (...args: unknown[]) => void;

/**
 * A Redis connection as mqemitter-redis uses it, with every channel under a prefix: Redis has one
 * channel space for all its databases and users, and ioredis's `keyPrefix` does not reach channels,
 * so two services on one Redis would get each other's MQTT messages. Only the channel names
 * change; a message carries its own topic. (The `MQEmitterRedisPrefix` of the library keeps one
 * wrapped listener per callback, and Aedes registers one callback for every filter of a client, so
 * an unsubscribe would leave the first listeners behind.)
 */
export class ChannelPrefix {
  private readonly _client: Redis;
  private readonly _prefix: string;
  /** What the library waits for when it ends the connection. */
  private readonly _ends: (() => void)[] = [];

  constructor(client: Redis, prefix: string) {
    this._client = client;
    this._prefix = prefix;
  }

  /** The wrapper under the type the library asks for; it calls only the methods below. */
  asRedis(): Redis {
    return this as unknown as Redis;
  }

  /** The events of the connection (`messageBuffer`, `pmessageBuffer`, `connect`, `error`, `end`). */
  on(event: string, listener: Listener): this {
    if (event !== 'end') {
      this._client.on(event, listener);
      return this;
    }
    let isTold = false;
    const once = (): void => {
      if (!isTold) {
        isTold = true;
        listener();
      }
    };
    this._ends.push(once);
    this._client.on(event, once);
    return this;
  }

  /**
   *
   */
  subscribe(channel: string, done?: () => void): void {
    this._settle(this._client.subscribe(this._prefix + channel), done);
  }

  /** A pattern of Redis (`*` where the filter had `+` or `#`). */
  psubscribe(pattern: string, done?: () => void): void {
    this._settle(this._client.psubscribe(this._prefix + pattern), done);
  }

  /**
   *
   */
  unsubscribe(channel: string, done?: () => void): void {
    this._settle(this._client.unsubscribe(this._prefix + channel), done);
  }

  /**
   *
   */
  punsubscribe(pattern: string, done?: () => void): void {
    this._settle(this._client.punsubscribe(this._prefix + pattern), done);
  }

  /**
   *
   */
  publish(channel: string, message: Buffer): Promise<number> {
    return this._client.publish(this._prefix + channel, message);
  }

  /**
   * Ends the connection. The library waits for its `end` event and does not look at the result of
   * the command. A connection that is away would never answer: ioredis refuses the command or
   * stops reconnecting without an `end`, so it is cut here and the library is told it ended.
   */
  async quit(): Promise<'OK'> {
    if (this._client.status === 'ready') {
      try {
        return await this._client.quit();
      } catch {
        // Lost while the command was on its way: cut below.
      }
    }
    this._client.disconnect();
    this._ends.forEach((end) => {
      end();
    });
    return 'OK';
  }

  /**
   * The library passes a callback and ignores the failure of a (un)subscribe: the callback is
   * called either way, as ioredis would call it, and the failure reaches the `error` event of the
   * connection when it is one of the connection.
   */
  private _settle(command: Promise<unknown>, done: (() => void) | undefined): void {
    void command.then(
      () => done?.(),
      () => done?.(),
    );
  }
}
