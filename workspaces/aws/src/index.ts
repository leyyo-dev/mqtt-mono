import './guard.ts';
import './literals.ts';

export {
  MQTT_AWS_CONFIG,
  MqttAwsConfig,
  type MqttAwsConf,
  type MqttAwsOptions,
} from './config/aws.config.ts';
export { MqttAws, MqttAwsSetup, type MqttAwsNative } from './aws.ts';
export { MqttAwsAuthItems, type MqttAwsAuth } from './mqtt-aws-auth.ts';
// The library, for its config builders and types; applications never install it.
export * as awsCrt from 'aws-crt';
