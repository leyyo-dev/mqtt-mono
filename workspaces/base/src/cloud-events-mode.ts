// leyyo-define:literal
const ITEMS = ['off', 'binary', 'structured'] as const;
/**
 * How an MQTT connection writes its messages as CloudEvents 1.0 (CNCF, MQTT binding): not at all
 * (`off`), the attributes as MQTT 5 user properties next to the data (`binary`), or the whole event
 * as the payload, `application/cloudevents+json` (`structured`, the only mode of MQTT 3.1.1). A
 * subscriber reads every mode.
 */
export type CloudEventsMode = (typeof ITEMS)[number];
/** Every value of `CloudEventsMode`. */
export const CloudEventsModeItems: readonly [CloudEventsMode, ...CloudEventsMode[]] = ITEMS;
