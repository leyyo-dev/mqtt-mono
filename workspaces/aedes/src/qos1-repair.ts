import type { Aedes } from 'aedes';
import { OwnHold } from './own-hold.ts';

/** A packet of Aedes, as far as it is used here. */
interface Sent {
  readonly qos?: number;
  readonly messageId?: number;
}

type Done = (error?: unknown) => void;
type Publish = (packet: Sent, client: unknown, done?: Done) => void;
type Authorize = (client: unknown, packet: Sent, done: Done) => void;

/**
 * Publishes a client's QoS 1 message before its PUBACK. Aedes answers PUBACK and publishes after
 * it, so a message whose publish failed (the Redis of a cluster is away) was acknowledged and
 * lost: its client never sent it again (mqtt-t392). Here the message is published as the last step
 * of its authorization, the only one before the PUBACK, and the publish Aedes asks for after the
 * PUBACK does nothing. When the publish fails there is no PUBACK and Aedes closes the client, as
 * for QoS 2; a client that keeps its message sends it again. What the publish delivers to the
 * publisher itself waits for the PUBACK (`OwnHold`).
 */
export class Qos1Repair {
  private static readonly _attached = new WeakSet<Aedes>();
  private readonly _published = new WeakSet<Sent>();

  /** Repairs the QoS 1 messages of a broker that listens; a second call for it does nothing. */
  static attach(native: Aedes): void {
    if (!Qos1Repair._attached.has(native)) {
      Qos1Repair._attached.add(native);
      new Qos1Repair(native);
    }
  }

  private constructor(native: Aedes) {
    const broker = native as unknown as { publish: Publish; authorizePublish: Authorize };
    const publish = broker.publish.bind(native);
    const authorize = broker.authorizePublish.bind(native);
    broker.authorizePublish = (client, packet, done): void => {
      authorize(client, packet, (error) => {
        // A will is authorized here too, has no message id and no PUBACK.
        const isRefused = error !== undefined && error !== null;
        if (isRefused || packet.qos !== 1 || packet.messageId === undefined) {
          done(error);
          return;
        }
        OwnHold.begin(client, packet);
        publish(packet, client, (failure) => {
          if (failure === undefined || failure === null) {
            this._published.add(packet);
          } else {
            OwnHold.end(client, packet);
          }
          done(failure);
        });
      });
    };
    broker.publish = (packet, client, done): void => {
      if (this._published.delete(packet)) {
        // The PUBACK is written.
        OwnHold.end(client, packet, done);
        return;
      }
      publish(packet, client, done);
    };
  }
}
