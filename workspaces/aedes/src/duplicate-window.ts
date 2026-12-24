/** How Aedes hands a message to a client: `deliver0` and `deliverQoS` of its client. */
type Deliver = (packet: Numbered, done: () => void) => void;

/** The number Aedes gives a message: the broker (pod) that took it and a counter of that broker. */
interface Numbered {
  readonly brokerId?: string;
  readonly brokerCounter?: number;
}

/** The client of Aedes, as far as it is used here; its types leave these members out. */
interface Deliverer {
  /** The highest counter delivered, by broker. */
  readonly duplicates: Record<string, number>;
  deliver0: Deliver;
  deliverQoS: Deliver;
}

/** The messages a client remembers; its copies of one message come in the same turn. */
const WINDOW = 64;

/**
 * Tells the copies of a message from a message that comes late. A client whose filters overlap is
 * handed one message once per filter, and Aedes drops the copies by its number: everything not
 * above the highest number it delivered. With a store on a server the messages of several
 * publishers overtake each other between their number and their delivery (each waits for its own
 * writes), and the overtaken one was dropped as a copy: a connected subscriber lost QoS 1 and 2
 * messages with nothing failing (mqtt-324, 2026-12-24). Here the last messages of a client are
 * remembered, and only one that was handed over before is a copy.
 */
export class DuplicateWindow {
  private readonly _seen = new Set<string>();
  /** Whether Aedes is delivering a message to this client right now. */
  private _isInside = false;

  /** Puts a window of its own in front of a client Aedes just took. */
  static watch(client: object): void {
    new DuplicateWindow(client as Deliverer);
  }

  private constructor(client: Deliverer) {
    for (const method of ['deliver0', 'deliverQoS'] as const) {
      const deliver = client[method];
      client[method] = (packet, done): void => {
        const { brokerId, brokerCounter } = packet;
        // Aedes hands a QoS 0 message from `deliverQoS` on to `deliver0`: still the same one.
        if (this._isInside || brokerId === undefined || brokerCounter === undefined) {
          deliver(packet, done);
          return;
        }
        // What Aedes compares with, read before `deliver` returns: a copy stays at its number.
        client.duplicates[brokerId] = this._isCopy(`${brokerId}:${String(brokerCounter)}`)
          ? brokerCounter
          : 0;
        this._isInside = true;
        try {
          deliver(packet, done);
        } finally {
          this._isInside = false;
        }
      };
    }
  }

  private _isCopy(id: string): boolean {
    if (this._seen.has(id)) {
      return true;
    }
    this._seen.add(id);
    if (this._seen.size > WINDOW) {
      const [oldest] = this._seen;
      this._seen.delete(oldest ?? id);
    }
    return false;
  }
}
