import { ErrorDef, TooManyRequestsError } from '@leyyo/core';
import { FQN } from '../namespace.ts';
import { MQTT_INTERNAL_PARAMS } from './internal-params.ts';

/**
 * The MQTT server refused a call for a limit of it: a quota exceeded (reason code 0x97 of a PUBACK
 * or a SUBACK), throttling. Retrying later or slower may help (429, `dsr.10.2`); the connection
 * stays up.
 */
@ErrorDef({
  message: 'MQTT {{connection}} refused the call: a limit was reached ({{op}})',
  fqn: FQN.of('MqttQuotaError'),
  internalParams: MQTT_INTERNAL_PARAMS,
})
export class MqttQuotaError extends TooManyRequestsError {}
