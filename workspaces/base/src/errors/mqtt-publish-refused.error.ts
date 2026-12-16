import { ErrorDef, ForbiddenError } from '@leyyo/core';
import { FQN } from '../namespace.ts';

/** The MQTT server refused a message, usually for want of a permission; the topic is in `sensitive`. */
@ErrorDef({
  message: 'MQTT {{connection}} refused a message',
  fqn: FQN.of('MqttPublishRefusedError'),
})
export class MqttPublishRefusedError extends ForbiddenError {}
