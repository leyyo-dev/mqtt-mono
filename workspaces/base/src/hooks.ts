import { HookSet, type MessagingHook } from '@leyyo/core';

/**
 * The hook of the MQTT client connections (`docs/hooks.md` of leyyo/common-mono): `opened` when a
 * connection opens, `closed` when it closes, and its endpoints (section 7): a subscriber declared
 * and observed, a publisher observed. Attached with `mqtts.hook(...)`.
 */
export type MqttHook = MessagingHook;

/** The hooks attached with `mqtts.hook(...)`; the base sends them its events. */
export const mqttHooks = new HookSet<MqttHook>('mqtt', '@leyyo/mqtt');
