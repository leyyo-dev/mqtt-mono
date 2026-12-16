import { ContentTooLargeError, ErrorDef } from '@leyyo/core';
import { FQN } from '../namespace.ts';

/** A message is over the size the MQTT server takes; sending it again does not help. */
@ErrorDef({
  message:
    'A message of {{bytes}} bytes is over the limit of {{limitBytes}} bytes of {{connection}}',
  fqn: FQN.of('MqttMessageTooLargeError'),
})
export class MqttMessageTooLargeError extends ContentTooLargeError {}
