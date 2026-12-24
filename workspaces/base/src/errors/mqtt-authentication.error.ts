import { BaseError, ErrorDef } from '@leyyo/core';
import { FQN } from '../namespace.ts';
import { MQTT_INTERNAL_PARAMS } from './internal-params.ts';

/**
 * The MQTT server refused the credentials or a grant the service needs (a bad user name or
 * password, not authorized, a bad authentication method): a problem of the setup (500), not of the
 * connection, so it never marks the connection down.
 */
@ErrorDef({
  message: 'MQTT {{connection}} refused the credentials or a grant ({{op}})',
  fqn: FQN.of('MqttAuthenticationError'),
  internalParams: MQTT_INTERNAL_PARAMS,
})
export class MqttAuthenticationError extends BaseError {}
