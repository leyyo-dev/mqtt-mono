import type { Duplex } from 'node:stream';

/** How Aedes hands a message to a client: `deliver0` and `deliverQoS` of its client. */
type Deliver = (packet: unknown, done: () => void) => void;

/** The client of Aedes, as far as it is used here; its types leave these members out. */
interface Deliverer {
  connackSent: boolean;
  deliver0: Deliver;
  deliverQoS: Deliver;
}

/**
 * Holds what Aedes would send a client back until the client got its CONNACK. Aedes restores the
 * subscriptions of a persistent session before it answers the connect and writes to a client that
 * still connects, so a message published meanwhile (by another client, or coming from another pod)
 * went out before the CONNACK: against MQTT-3.2.0-1, and MQTT.js never tells such a client
 * connected (mqtt-358, 2026-12-23). The held messages follow the CONNACK in their order; when the
 * connection ends first they go to Aedes as they are, which has its own answer for a client that
 * is gone.
 */
export class ConnackHold {
  private static readonly _holds = new WeakMap<object, ConnackHold>();
  private _held: (() => void)[] | undefined = [];

  /** Holds the messages of a client Aedes just took, until `release` or the end of its stream. */
  static watch(client: object, stream: Duplex): void {
    const hold = new ConnackHold(client as Deliverer);
    ConnackHold._holds.set(client, hold);
    stream.once('close', () => {
      hold._release();
    });
  }

  /** The CONNACK of the client was sent: what was held goes out. */
  static release(client: object): void {
    ConnackHold._holds.get(client)?._release();
  }

  private constructor(client: Deliverer) {
    for (const method of ['deliver0', 'deliverQoS'] as const) {
      const deliver = client[method];
      client[method] = (packet, done): void => {
        if (this._held === undefined || client.connackSent) {
          deliver(packet, done);
          return;
        }
        this._held.push(() => {
          deliver(packet, done);
        });
      };
    }
  }

  private _release(): void {
    const held = this._held;
    this._held = undefined;
    held?.forEach((send) => {
      send();
    });
  }
}
