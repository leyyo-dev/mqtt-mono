import type { Socket } from 'node:net';
import { Duplex } from 'node:stream';

/** Where the scan of the MQTT stream stands. */
type ScanState = 'header' | 'length' | 'body' | 'off';

/**
 * A client's socket as Aedes sees it, with a limit on the size of an MQTT packet. It reads the fixed
 * header of every packet (the remaining length) as the bytes arrive and, when a packet is larger
 * than `maxBytes`, calls `onTooLarge` and destroys the socket before any byte of that packet
 * reaches Aedes, so a packet is never buffered past the limit, not even before the client is
 * authenticated. Aedes 1.x and mqtt-packet 9 have no such limit of their own. Writes go to the
 * socket as they are.
 */
export class PacketLimitStream extends Duplex {
  private readonly _socket: Socket;
  private readonly _maxBytes: number;
  private readonly _onTooLarge: (length: number) => void;
  private _state: ScanState = 'header';
  /** The remaining length read so far, while in `length`. */
  private _length = 0;
  /** The multiplier of the next byte of the remaining length. */
  private _multiplier = 1;
  /** How many bytes of the remaining length were read. */
  private _lengthBytes = 0;
  /** The bytes of the current packet's body still to come, while in `body`. */
  private _bodyLeft = 0;

  /**
   * Wraps `socket`.
   * @param socket the client's socket.
   * @param maxBytes the largest remaining length taken.
   * @param onTooLarge called once with the remaining length of a packet over the limit.
   */
  constructor(socket: Socket, maxBytes: number, onTooLarge: (length: number) => void) {
    super();
    this._socket = socket;
    this._maxBytes = maxBytes;
    this._onTooLarge = onTooLarge;
    socket.on('data', (chunk: Buffer) => {
      if (!this._scan(chunk)) {
        this._onTooLarge(this._length);
        this.destroy();
        return;
      }
      if (!this.push(chunk)) {
        socket.pause();
      }
    });
    socket.on('end', () => {
      this.push(null);
    });
    socket.on('error', (e) => {
      this.destroy(e);
    });
    socket.on('close', () => {
      if (!this.destroyed) {
        this.destroy();
      }
    });
  }

  /**
   *
   */
  override _read(): void {
    this._socket.resume();
  }

  /**
   *
   */
  override _write(
    chunk: Buffer,
    _encoding: BufferEncoding,
    callback: (e?: Error | null) => void,
  ): void {
    if (this._socket.write(chunk)) {
      callback();
      return;
    }
    this._socket.once('drain', () => {
      callback();
    });
  }

  /**
   *
   */
  override _final(callback: (e?: Error | null) => void): void {
    this._socket.end(() => {
      callback();
    });
  }

  /**
   *
   */
  override _destroy(e: Error | null, callback: (e?: Error | null) => void): void {
    if (!this._socket.destroyed) {
      this._socket.destroy();
    }
    callback(e);
  }

  /** Walks the packets of `chunk`; false when a packet is over the limit. */
  private _scan(chunk: Buffer): boolean {
    let position = 0;
    while (position < chunk.length && this._state !== 'off') {
      if (this._state === 'header') {
        position++;
        this._state = 'length';
        this._length = 0;
        this._multiplier = 1;
        this._lengthBytes = 0;
        continue;
      }
      if (this._state === 'length') {
        const byte = chunk[position] ?? 0;
        position++;
        this._length += (byte & 0x7f) * this._multiplier;
        this._multiplier *= 128;
        this._lengthBytes++;
        if ((byte & 0x80) === 0) {
          if (this._length > this._maxBytes) {
            return false;
          }
          this._bodyLeft = this._length;
          this._state = this._bodyLeft === 0 ? 'header' : 'body';
        } else if (this._lengthBytes === 4) {
          // A malformed length: mqtt-packet refuses it and Aedes closes the connection.
          this._state = 'off';
        }
        continue;
      }
      const taken = Math.min(this._bodyLeft, chunk.length - position);
      position += taken;
      this._bodyLeft -= taken;
      if (this._bodyLeft === 0) {
        this._state = 'header';
      }
    }
    return true;
  }
}
