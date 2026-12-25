import type { MqttWireOutgoing } from './base.ts';

/** The bytes of a variable byte integer (a packet's lengths). */
const lengthBytes = (value: number): number =>
  value < 128 ? 1 : value < 16_384 ? 2 : value < 2_097_152 ? 3 : 4;

/** The bytes of a text: two for its length, then its UTF-8. */
const textBytes = (text: string): number => 2 + Buffer.byteLength(text);

/**
 * The bytes of the whole PUBLISH packet of a message, as a server counts them against its maximum
 * packet size (MQTT 5 §2.1.4, §3.3): the header, the topic, the properties and the payload. For the
 * drivers.
 */
export function publishBytesOf(
  topic: string,
  message: MqttWireOutgoing,
  hasProperties: boolean,
): number {
  let properties = 0;
  if (hasProperties) {
    properties += 1 + textBytes(message.contentType);
    properties += message.expirySeconds === undefined ? 0 : 5;
    for (const [name, value] of Object.entries(message.headers)) {
      properties += 1 + textBytes(name) + textBytes(value);
    }
  }
  const rest =
    textBytes(topic) +
    (message.qos > 0 ? 2 : 0) +
    (hasProperties ? lengthBytes(properties) + properties : 0) +
    message.payload.byteLength;
  return 1 + lengthBytes(rest) + rest;
}
