// The literals of the package get their FQNs here (the literal files hold only their
// lists): their texts are under these FQNs, and they are `literal` stereotypes.
import { defineLiteral } from '@leyyo/core';
import { MqttConnectionScopeItems } from './mqtt-connection-scope.ts';
import { FQN } from './namespace.ts';
import { MqttFormatItems } from './mqtt-format.ts';

defineLiteral(MqttConnectionScopeItems, FQN.of('MqttConnectionScope'));
defineLiteral(MqttFormatItems, FQN.of('MqttFormat'));
