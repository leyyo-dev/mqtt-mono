import { ContentTooLargeError, ErrorDef } from '@leyyo/core';
import { FQN } from '../leyyo/namespace.ts';
import { MQTT_INTERNAL_PARAMS } from './internal-params.ts';

/** A message is over the size the MQTT server takes; sending it again does not help. */
@ErrorDef(FQN, {
  message:
    'MQTT {{connection}} refused a message of {{bytes}} bytes: the limit is {{limitBytes}} bytes',
  internalParams: MQTT_INTERNAL_PARAMS,
})
export class MqttMessageTooLargeError extends ContentTooLargeError {}
