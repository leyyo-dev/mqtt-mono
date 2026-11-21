// leyyo-define:literal
const ITEMS = ['x509', 'sigv4', 'none'] as const;
/**
 * How an AWS IoT connection signs in: X.509 from the certificate files over MQTT (port 8883),
 * SigV4 over WebSocket (port 443), or nothing of Leyyo's own (a plain MQTT 5 server on port 1883,
 * or the TLS and the authorizer given in `.native(...)`).
 */
export type MqttAwsAuth = (typeof ITEMS)[number];
/** Every value of `MqttAwsAuth`. */
export const MqttAwsAuthItems: readonly [MqttAwsAuth, ...MqttAwsAuth[]] = ITEMS;
