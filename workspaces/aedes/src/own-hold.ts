/** How Aedes hands a message to a client: `deliver0` and `deliverQoS` of its client. */
type Deliver = (packet: { readonly clientId?: string }, done: () => void) => void;

/** The client of Aedes, as far as it is used here; its types leave these members out. */
interface Deliverer {
  readonly id: string;
  deliver0: Deliver;
  deliverQoS: Deliver;
}

/** A delivery that waits for the PUBACK of every publish up to `last`. */
interface Held {
  readonly last: number;
  readonly send: () => void;
}

/**
 * Holds the messages a client gets of its own publishes until their PUBACK is written. The broker
 * acknowledges a QoS 1 message after its publish (`Qos1Repair`), which hands it to the
 * subscribers first; a client that subscribes to its own topic got its message before the PUBACK,
 * and MQTT.js reads the packets of a connection one after another, each once the handler of the
 * one before ended. So a slow handler of the message kept its own publish waiting, past
 * `callTimeoutMs` as a false timeout (mqtt-t397). The messages keep their order; those of other
 * publishers are never held.
 * A publish ends for Aedes, which then reads on, once the messages of its client's own publishes
 * are written, as without the hold: a client that never reads them would otherwise fill the memory
 * of the broker (mqtt-t399).
 */
export class OwnHold {
  private static readonly _holds = new WeakMap<object, OwnHold>();
  /** The publishes without a PUBACK yet, by packet, oldest first, each with its number. */
  private readonly _open = new Map<object, number>();
  private readonly _held: Held[] = [];
  private _last = 0;
  /** The client's own messages handed to Aedes and not written yet. */
  private _unwritten = 0;
  /** The publishes that wait until every own message is written. */
  private _ended: (() => void)[] = [];
  /** Whether a held message goes out now: Aedes hands QoS 0 from `deliverQoS` to `deliver0`. */
  private _isSending = false;

  /** Puts a hold of its own in front of a client Aedes just took. */
  static watch(client: object): void {
    OwnHold._holds.set(client, new OwnHold(client as Deliverer));
  }

  /** A QoS 1 message of the client is about to be published. */
  static begin(client: unknown, packet: object): void {
    const hold = OwnHold._of(client);
    hold?._open.set(packet, ++hold._last);
  }

  /**
   * The PUBACK of the message was written, or none will be: its publish failed. `done` is called
   * once the client's own messages that go out by now are written, or its connection closed.
   */
  static end(client: unknown, packet: object, done?: () => void): void {
    const hold = OwnHold._of(client);
    if (hold === undefined) {
      done?.();
      return;
    }
    if (hold._open.delete(packet)) {
      hold._release();
    }
    if (done !== undefined) {
      hold._ended.push(done);
      hold._settle();
    }
  }

  private static _of(client: unknown): OwnHold | undefined {
    return typeof client === 'object' && client !== null ? OwnHold._holds.get(client) : undefined;
  }

  private constructor(client: Deliverer) {
    for (const method of ['deliver0', 'deliverQoS'] as const) {
      const deliver = client[method];
      client[method] = (packet, done): void => {
        if (this._isSending || packet.clientId === undefined || packet.clientId !== client.id) {
          deliver(packet, done);
          return;
        }
        if (this._open.size === 0 && this._held.length === 0) {
          this._write((written) => {
            deliver(packet, written);
          }, done);
          return;
        }
        this._held.push({
          last: this._last,
          send: () => {
            this._write((written) => {
              deliver(packet, written);
            });
          },
        });
        // The publish waits for this answer before its PUBACK.
        done();
      };
    }
  }

  /** Hands an own message to Aedes, which may hand it on to `deliver0` in the same call. */
  private _write(send: (written: () => void) => void, done?: () => void): void {
    this._unwritten++;
    this._isSending = true;
    try {
      send(() => {
        this._unwritten--;
        done?.();
        this._settle();
      });
    } finally {
      this._isSending = false;
    }
  }

  /** Ends the publishes that waited, once every own message is written. */
  private _settle(): void {
    if (this._unwritten === 0) {
      const ended = this._ended;
      this._ended = [];
      ended.forEach((done) => {
        done();
      });
    }
  }

  /** Sends what waited, in its order, up to the first delivery whose publishes are still open. */
  private _release(): void {
    const [oldest = Infinity] = this._open.values();
    while ((this._held[0]?.last ?? Infinity) < oldest) {
      this._held.shift()?.send();
    }
  }
}
