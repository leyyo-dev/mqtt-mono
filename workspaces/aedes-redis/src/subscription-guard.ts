import { MqttUnavailableError } from '@leyyo/mqtt';
import type { RedisLink } from './redis-link.ts';

/** A change of the subscriptions of a persistent session, as Aedes asks the persistence for it. */
type Change = (client: { readonly id: string }, subs: readonly unknown[]) => Promise<unknown>;

/**
 * The changes of the subscriptions of persistent sessions, asked of the persistence so that every
 * one of them ends. The persistence publishes a change to all pods and waits, without a limit,
 * until its own pod got it back, with one waiter per client and first filter. Two ways lost the
 * waiter, and the client never got its SUBACK (mqtt-324):
 * - Aedes asks once for every filter of a SUBSCRIBE, each time with all its filters: the second
 *   ask replaced the waiter of the first. Asks with the same list are now one ask, and the changes
 *   of a client go one after the other.
 * - Redis was lost, or failed over, between the publish and its return. Such a change now fails,
 *   and Aedes closes the client, like every client with a command on its way.
 */
export class SubscriptionGuard {
  private readonly _link: RedisLink;
  private readonly _unavailable: Record<string, unknown>;
  /** The last change of each client that has one on its way. */
  private readonly _last = new Map<string, Promise<unknown>>();
  /** The asks by the list of a SUBSCRIBE or UNSUBSCRIBE. */
  private readonly _asked = new WeakMap<readonly unknown[], Promise<unknown>>();

  /**
   * The guard of a pod.
   * @param link Tells the loss of the Redis connections.
   * @param unavailable The params of the 503 a change that was cut off fails with.
   */
  constructor(link: RedisLink, unavailable: Record<string, unknown>) {
    this._link = link;
    this._unavailable = unavailable;
  }

  /** Puts the guard in front of the persistence. */
  protect(persistence: object): void {
    const store = persistence as Record<string, Change>;
    for (const method of ['addSubscriptions', 'removeSubscriptions'] as const) {
      const change = store[method];
      if (change !== undefined) {
        store[method] = (client, subs) =>
          this._ask(client.id, subs, () => Reflect.apply(change, persistence, [client, subs]));
      }
    }
  }

  private _ask(
    clientId: string,
    subs: readonly unknown[],
    change: () => Promise<unknown>,
  ): Promise<unknown> {
    const same = this._asked.get(subs);
    if (same !== undefined) {
      return same;
    }
    const before = this._last.get(clientId) ?? Promise.resolve();
    const run = (): Promise<unknown> => this._untilLost(change);
    const asked = before.then(run, run);
    this._asked.set(subs, asked);
    this._last.set(clientId, asked);
    const forget = (): void => {
      if (this._last.get(clientId) === asked) {
        this._last.delete(clientId);
      }
    };
    asked.then(forget, forget);
    return asked;
  }

  /** The change, or its failure as soon as one of the Redis connections is lost. */
  private _untilLost(change: () => Promise<unknown>): Promise<unknown> {
    return new Promise((resolve, reject) => {
      const forget = this._link.onLost(() => {
        reject(new MqttUnavailableError({ ...this._unavailable, op: 'subscriptions' }));
      });
      change().then(resolve, reject).finally(forget);
    });
  }
}
