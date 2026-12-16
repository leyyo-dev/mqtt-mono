import { ErrorDef, GatewayTimeoutError } from '@leyyo/core';
import { FQN } from '../namespace.ts';

/**
 * One call of the MQTT server ran out of time: an acknowledgement did not come in time. Retrying
 * later may help (504, `dsr.10.2`); the connection stays up.
 */
@ErrorDef({
  message: 'MQTT {{connection}} did not finish the call in time ({{op}})',
  fqn: FQN.of('MqttTimeoutError'),
})
export class MqttTimeoutError extends GatewayTimeoutError {}
