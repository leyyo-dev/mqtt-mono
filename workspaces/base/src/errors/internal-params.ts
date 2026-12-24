/**
 * The params of the package's errors that tell the inside of the service: the code that catches
 * an error reads them and the log writes them, but no caller gets them (`internalParams` of
 * `@ErrorDef`), so the default answer of a refused publish or subscription names no connection,
 * driver, topic or topic filter. A service that wants one in its answer turns the error into its
 * own.
 */
export const MQTT_INTERNAL_PARAMS: readonly string[] = ['connection', 'driver', 'topic', 'filter'];
