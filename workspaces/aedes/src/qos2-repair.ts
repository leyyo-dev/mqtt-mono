import { logger } from '@leyyo/core';
import type { Aedes } from 'aedes';
import { FQN } from './leyyo/namespace.ts';

/** A client and a packet of Aedes, as far as they are used here. */
interface Sender {
  readonly id: string;
}
interface Sent {
  readonly qos?: number;
  readonly messageId?: number;
}

/** The part of the persistence of Aedes that keeps the QoS 2 messages a client sent. */
interface IncomingStore {
  incomingGetPacket(client: Sender, packet: Sent): Promise<unknown>;
  incomingDelPacket(client: Sender, packet: Sent): Promise<unknown>;
}

type Done = (error?: unknown) => void;
type Publish = (packet: Sent, client: Sender | Done | null, done?: Done) => void;

const log = logger.named(FQN.of('AedesProvider'));

/** The most QoS 2 messages remembered as stored but not published; the oldest goes first. */
const MAX_UNPUBLISHED = 10_000;

/** A message id no client can send. */
const NO_MESSAGE_ID = -1;

/**
 * Keeps a QoS 2 message whose publish failed from being answered as a duplicate. Aedes stores a
 * QoS 2 message, then publishes it, then answers PUBREC; when the publish fails (the message queue
 * of a cluster lost its server between the two steps) the client is closed and sends the message
 * again, and Aedes finds it stored and answers PUBREC without ever publishing it: the message was
 * lost, acknowledged (mqtt-358, 2026-12-23). Here the stored message is removed when its publish
 * fails; when that fails too (the store is away as well) the message is remembered in this
 * process, and the next time it comes it is not a duplicate. A client that comes back on another
 * pod after both failed is not covered.
 */
export class Qos2Repair {
  private static readonly _attached = new WeakSet<Aedes>();
  private readonly _unpublished = new Set<string>();

  /** Repairs the QoS 2 messages of a broker that listens; a second call for it does nothing. */
  static attach(native: Aedes): void {
    if (!Qos2Repair._attached.has(native)) {
      Qos2Repair._attached.add(native);
      new Qos2Repair(native);
    }
  }

  private constructor(native: Aedes) {
    const broker = native as unknown as { publish: Publish; persistence: IncomingStore };
    const store = broker.persistence;
    const publish = broker.publish.bind(native);
    broker.publish = (packet, client, done): void => {
      if (typeof client !== 'object' || client === null || packet.qos !== 2 || done === undefined) {
        publish(packet, client, done);
        return;
      }
      publish(packet, client, (error) => {
        if (error === undefined || error === null) {
          done();
          return;
        }
        store.incomingDelPacket(client, packet).then(
          () => {
            done(error);
          },
          () => {
            this._remember(client, packet);
            done(error);
          },
        );
      });
    };
    const get = store.incomingGetPacket.bind(store);
    store.incomingGetPacket = (client, packet): Promise<unknown> => {
      if (this._unpublished.delete(this._key(client, packet))) {
        // Asked as a message no client can send (ids are 1 to 65535), so the store itself answers
        // "not stored": Aedes then stores the message again and publishes it.
        return get(client, { messageId: NO_MESSAGE_ID });
      }
      return get(client, packet);
    };
  }

  private _key(client: Sender, packet: Sent): string {
    return `${client.id}\n${String(packet.messageId)}`;
  }

  private _remember(client: Sender, packet: Sent): void {
    if (this._unpublished.size >= MAX_UNPUBLISHED) {
      const [oldest] = this._unpublished;
      if (oldest !== undefined) {
        this._unpublished.delete(oldest);
      }
    }
    this._unpublished.add(this._key(client, packet));
    // The client id names a device (personal data), so it is not logged.
    log.warn(
      'a QoS 2 message was stored but not published, and could not be removed; it is published when its client sends it again to this pod',
    );
  }
}
