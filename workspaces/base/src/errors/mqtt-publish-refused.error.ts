import { ErrorDef, ForbiddenError } from '@leyyo/core';
import { FQN } from '../leyyo/namespace.ts';
import { MQTT_INTERNAL_PARAMS } from './internal-params.ts';

/** The MQTT server refused a message, usually for want of a permission; the topic is in `sensitive`. */
@ErrorDef(FQN, {
  message: 'MQTT {{connection}} refused a message',
  internalParams: MQTT_INTERNAL_PARAMS,
})
export class MqttPublishRefusedError extends ForbiddenError {}
