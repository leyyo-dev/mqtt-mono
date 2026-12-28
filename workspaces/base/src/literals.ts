// The literals of the package get their FQNs here (the literal files hold only their
// lists): their texts are under these FQNs, and they are `literal` stereotypes.
import { defineLiteral } from '@leyyo/core';
import { CloudEventsModeItems } from './cloud-events-mode.ts';
import { MqttConnectionScopeItems } from './mqtt-connection-scope.ts';
import { FQN } from './leyyo/namespace.ts';
import { MqttFormatItems } from './mqtt-format.ts';
import { SubscriberStatusItems } from './subscriber-status.ts';

defineLiteral(CloudEventsModeItems, FQN.of('CloudEventsMode'));
defineLiteral(MqttConnectionScopeItems, FQN.of('MqttConnectionScope'));
defineLiteral(MqttFormatItems, FQN.of('MqttFormat'));
defineLiteral(SubscriberStatusItems, FQN.of('SubscriberStatus'));
