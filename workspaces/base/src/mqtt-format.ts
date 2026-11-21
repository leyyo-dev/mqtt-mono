// leyyo-define:literal
const ITEMS = ['json', 'text', 'binary'] as const;
/** How a payload is read and written: JSON (the default), UTF-8 text or the bytes as they are. */
export type MqttFormat = (typeof ITEMS)[number];
/** Every value of `MqttFormat`. */
export const MqttFormatItems: readonly [MqttFormat, ...MqttFormat[]] = ITEMS;
