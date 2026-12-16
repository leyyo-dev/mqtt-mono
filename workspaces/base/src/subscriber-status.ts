// leyyo-define:literal
const ITEMS = ['running', 'starting', 'paused', 'down'] as const;
/**
 * How a subscriber of the pod is doing: it takes messages (`running`), its subscribe is under way
 * (`starting`), a pause of the hub holds it (`paused`), or it should take messages and does not
 * (`down`: the server refused it again after a new session and it is tried again in the
 * background, or a resume failed and is tried again in the background).
 */
export type SubscriberStatus = (typeof ITEMS)[number];
/** Every value of `SubscriberStatus`. */
export const SubscriberStatusItems: readonly [SubscriberStatus, ...SubscriberStatus[]] = ITEMS;
