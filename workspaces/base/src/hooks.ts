import { HookSet, type SourceHook } from '@leyyo/core';

/**
 * The hook of the MQTT client connections (`docs/hooks.md` of leyyo/common-mono): `opened` when a
 * connection opens, `closed` when it closes. Attached with `mqtts.hook(...)`.
 */
export type MqttHook = SourceHook;

/** The hooks attached with `mqtts.hook(...)`; the base sends them its events. */
export const mqttHooks = new HookSet<MqttHook>('mqtt', '@leyyo/mqtt');
