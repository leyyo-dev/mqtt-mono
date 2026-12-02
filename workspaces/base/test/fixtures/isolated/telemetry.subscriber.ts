import {
  asl,
  Fqn,
  type HandlerContext,
  Input,
  Isolated,
  isolated,
  Lazy,
  logger,
  NotFoundError,
  Output,
} from '@leyyo/core';
import { MQTT_MESSAGE, mqttCall, MqttSubscriber, OnTopic } from '@leyyo/mqtt';

const log = logger.named('mqtt-test.IsolatedTelemetrySubscriber');

/** A subscriber whose every message runs in a worker thread of its own. */
@Fqn('mqtt-test.IsolatedTelemetrySubscriber')
@Lazy()
@Isolated()
@MqttSubscriber()
export class IsolatedTelemetrySubscriber {
  /** Logs what the worker thread saw of the message, or fails or waits as its data says. */
  @OnTopic('isolated/+/telemetry')
  @Input('string')
  @Output('undefined')
  async received(data: string, ctx: HandlerContext): Promise<void> {
    const message = ctx.get(MQTT_MESSAGE);
    if (data === 'missing') {
      throw new NotFoundError({ entity: 'device', id: message.topic });
    }
    if (data === 'wait') {
      const signal = isolated.signal;
      log.info('message waiting');
      await new Promise<void>((resolve) => {
        signal?.addEventListener('abort', () => {
          log.info('message aborted');
          resolve();
        });
      });
      return;
    }
    // The topic is personal data (`mqttCall.topic` is `pii`): the line masks it, so it says in
    // booleans whether the message and the context field carried the topic as it was published.
    log.info('message handled', {
      data,
      topic: message.topic,
      isTopicIntact: message.topic === 'isolated/d-1/telemetry',
      isTopicInContext: mqttCall.topic === message.topic,
      filter: message.filter,
      isWorker: isolated.isWorker,
      kind: asl.kind ?? '',
      correlationId: asl.correlationId ?? '',
    });
  }
}
