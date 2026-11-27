/**
 * MQTT.js, the library of the driver, for its types and for what Leyyo does not offer:
 * `import { mqttjs } from '@leyyo/mqtt-js/sdk'`; applications never install it. Kept out of the
 * main entry, so importing the driver loads no library; the driver loads it when a connection
 * opens.
 */
export * as mqttjs from 'mqtt';
