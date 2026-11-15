import { testResets } from '@leyyo/core';

/** A counter of `@leyyo/app-infra`, as far as MQTT uses it. */
interface MetricCounter {
  inc(labels: Readonly<Record<string, string>>, value?: number): void;
}

/** A histogram of `@leyyo/app-infra`, as far as MQTT uses it. */
interface MetricHistogram {
  observe(labels: Readonly<Record<string, string>>, value: number): void;
}

/** The part of `metrics` of `@leyyo/app-infra` MQTT needs. */
export interface MetricFactory {
  createCounter(config: {
    name: string;
    help: string;
    labelNames: readonly string[];
  }): MetricCounter;
  createHistogram(config: {
    name: string;
    help: string;
    labelNames: readonly string[];
  }): MetricHistogram;
}

/**
 * How a received message ended: handled, failed in its handler, a payload it could not read, or
 * dropped because its subscriber held `maxPending` messages already.
 */
export type MqttReceiveResult = 'ok' | 'failed' | 'invalid' | 'dropped';

/** The `topic` label of a message published without a template. */
export const DIRECT_TOPIC = '(direct)';

/**
 * The Prometheus metrics of the MQTT connections. Nothing is measured until the host attaches
 * them, which it does only when the application has imported `@leyyo/app-infra`. Labels never
 * carry a filled topic: a published message is labelled with its template, a received one with
 * the filter of its subscription.
 */
export interface MqttMetrics {
  /** Creates the metrics once; later calls do nothing. */
  attach(factory: MetricFactory): void;
  /** Counts a published message by the template of its topic (`DIRECT_TOPIC` without one). */
  published(connection: string, template: string): void;
  /**
   * Counts a received message by the filter that matched it; a handled one (`ok`, `failed`) also
   * gives how long its handler took.
   */
  received(connection: string, filter: string, result: MqttReceiveResult, seconds?: number): void;
  /** Only for tests: forgets the metrics, so another factory can be attached. */
  $testReset(): void;
}

class MqttMetricsImpl implements MqttMetrics {
  private _published: MetricCounter | undefined;
  private _received: MetricCounter | undefined;
  private _duration: MetricHistogram | undefined;

  attach(factory: MetricFactory): void {
    if (this._published !== undefined) {
      return;
    }
    this._published = factory.createCounter({
      name: 'mqtt_messages_published_total',
      help: 'Messages published, by the template of their topic',
      labelNames: ['connection', 'topic'],
    });
    this._received = factory.createCounter({
      name: 'mqtt_messages_received_total',
      help: 'Messages received, by the filter that matched them and how their handling ended',
      labelNames: ['connection', 'filter', 'result'],
    });
    this._duration = factory.createHistogram({
      name: 'mqtt_message_duration_seconds',
      help: 'How long the handler of a received message took',
      labelNames: ['connection', 'filter'],
    });
  }

  published(connection: string, template: string): void {
    this._published?.inc({ connection, topic: template });
  }

  received(connection: string, filter: string, result: MqttReceiveResult, seconds?: number): void {
    this._received?.inc({ connection, filter, result });
    if (seconds !== undefined) {
      this._duration?.observe({ connection, filter }, seconds);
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
