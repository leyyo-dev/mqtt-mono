import { ErrorDef, ServiceUnavailableError } from '@leyyo/core';
import { FQN } from '../namespace.ts';
import { MQTT_INTERNAL_PARAMS } from './internal-params.ts';

/**
 * The MQTT server could not be reached, the connection broke or it failed a call; retrying later
 * may help. The only class of the area that marks an optional connection down (503, `dsr.10.1`).
 */
@ErrorDef({
  message: 'MQTT {{connection}} is unavailable ({{op}})',
  fqn: FQN.of('MqttUnavailableError'),
  internalParams: MQTT_INTERNAL_PARAMS,
})
export class MqttUnavailableError extends ServiceUnavailableError {}
