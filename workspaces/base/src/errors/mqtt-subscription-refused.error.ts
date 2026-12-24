import { ErrorDef, ForbiddenError } from '@leyyo/core';
import { FQN } from '../namespace.ts';
import { MQTT_INTERNAL_PARAMS } from './internal-params.ts';

/** The MQTT server refused a subscription, usually for want of a permission. */
@ErrorDef({
  message: 'MQTT {{connection}} refused the subscription to the {{filter}} topic filter',
  fqn: FQN.of('MqttSubscriptionRefusedError'),
  internalParams: MQTT_INTERNAL_PARAMS,
})
export class MqttSubscriptionRefusedError extends ForbiddenError {}
