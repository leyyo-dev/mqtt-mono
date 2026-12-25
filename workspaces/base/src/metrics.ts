import { metricFactory, testResets, type MetricCounter, type MetricHistogram } from '@leyyo/core';

/**
 * How a received message ended: handled, failed in its handler, a payload it could not read,
 * dropped because its subscriber held `maxPending` messages already, expired: received after
 * its deadline (`deadline` of `publish`) and not handled, or unmatched: no subscriber of the
 * connection has a filter for it (`UNMATCHED_FILTER`).
 */
export type MqttReceiveResult = 'ok' | 'failed' | 'invalid' | 'dropped' | 'expired' | 'unmatched';

/** The `filter` label of a received message that no subscriber has a filter for. */
export const UNMATCHED_FILTER = '(none)';

/** The `topic` label of a message published without a template. */
export const DIRECT_TOPIC = '(direct)';

/**
 * The Prometheus metrics of the MQTT connections, created through `metricFactory` of `@leyyo/core`
 * at their first use. Nothing is measured until the application plugs a metrics package into the
 * core. Labels never
 * carry a filled topic: a published message is labelled with its template, a received one with
 * the filter of its subscription.
 */
export interface MqttMetrics {
  /** Counts a published message by the template of its topic (`DIRECT_TOPIC` without one). */
  published(connection: string, template: string): void;
  /**
   * Counts a received message by the filter that matched it; a handled one (`ok`, `failed`) also
   * gives how long its handler took.
   */
  received(connection: string, filter: string, result: MqttReceiveResult, seconds?: number): void;
  /** Only for tests: forgets the metrics, so they are created again at their next use. */
  $testReset(): void;
}

class MqttMetricsImpl implements MqttMetrics {
  private _published: MetricCounter | undefined;
  private _received: MetricCounter | undefined;
  private _duration: MetricHistogram | undefined;

  published(connection: string, template: string): void {
    this._published ??= metricFactory.createCounter({
      name: 'mqtt_messages_published_total',
      help: 'Messages published, by the template of their topic',
      labelNames: ['connection', 'topic'],
    });
    this._published.inc({ connection, topic: template });
  }

  received(connection: string, filter: string, result: MqttReceiveResult, seconds?: number): void {
    this._received ??= metricFactory.createCounter({
      name: 'mqtt_messages_received_total',
      help: 'Messages received, by the filter that matched them and how their handling ended',
      labelNames: ['connection', 'filter', 'result'],
    });
    this._received.inc({ connection, filter, result });
    if (seconds !== undefined) {
      this._duration ??= metricFactory.createHistogram({
        name: 'mqtt_message_duration_seconds',
        help: 'How long the handler of a received message took',
        labelNames: ['connection', 'filter'],
      });
      this._duration.observe({ connection, filter }, seconds);
    }
  }

  $testReset(): void {
    this._published = undefined;
    this._received = undefined;
    this._duration = undefined;
  }
}

/** The metrics of the MQTT connections of the process. */
export const mqttMetrics: MqttMetrics = new MqttMetricsImpl();

// Back to the start in a test: testResets.$testRun() of @leyyo/core.
testResets.register('leyyo.mqtt.metrics', () => {
  mqttMetrics.$testReset();
});
