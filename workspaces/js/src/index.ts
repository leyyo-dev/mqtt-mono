import './guard.ts';

export {
  MQTT_JS_CONFIG,
  MqttJsConfig,
  type MqttJsOptions,
  type MqttJsProtocolVersion,
} from './config/js.config.ts';
export { MqttJs, MqttJsSetup, type MqttJsNative } from './js.ts';
// The library, for its types and for what Leyyo does not offer; applications never install it.
export * as mqttjs from 'mqtt';
