import { ErrorDef, ForbiddenError } from '@leyyo/core';
import { FQN } from '../namespace.ts';

/** The MQTT server refused a subscription, usually for want of a permission. */
@ErrorDef({
  message: 'MQTT {{connection}} refused the subscription to {{filter}}',
  fqn: FQN.of('MqttSubscriptionRefusedError'),
})
export class MqttSubscriptionRefusedError extends ForbiddenError {}
