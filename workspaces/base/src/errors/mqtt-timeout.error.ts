import { ErrorDef, GatewayTimeoutError } from '@leyyo/core';
import { FQN } from '../leyyo/namespace.ts';
import { MQTT_INTERNAL_PARAMS } from './internal-params.ts';

/**
 * One call of the MQTT server ran out of time: an acknowledgement did not come in time. Retrying
 * later may help (504, `dsr.10.2`); the connection stays up.
 */
@ErrorDef(FQN, {
  message: 'MQTT {{connection}} did not finish the call in time ({{op}})',
  internalParams: MQTT_INTERNAL_PARAMS,
})
export class MqttTimeoutError extends GatewayTimeoutError {}
