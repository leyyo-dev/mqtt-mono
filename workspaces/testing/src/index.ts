// The shared tests of the mqtt packages. They need Vitest, so they live in this test-only
// package (a dev dependency); the fakes that need no Vitest stay in `@leyyo/mqtt/testing`.
import './leyyo/guard.ts';

export { mqttSuite, type MqttSuiteFactory, type MqttSuiteTarget } from './suite.ts';
