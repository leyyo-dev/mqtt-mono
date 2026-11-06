import { ErrorDef, ServiceUnavailableError } from '@leyyo/core';
import { FQN } from '../fqn.ts';

/** The MQTT server could not be reached or refused a call; retrying later may help. */
@ErrorDef({ message: 'MQTT {{mqtt}} is unavailable ({{op}})', fqn: FQN.of('MqttUnavailableError') })
export class MqttUnavailableError extends ServiceUnavailableError {}
