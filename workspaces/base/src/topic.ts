import { DeveloperError } from '@leyyo/core';

/** Topic names and filters of MQTT: checks, matching and templates. */
export interface MqttTopic {
  /**
   * Checks a topic to publish to: at least two segments separated by `/`, the first one kebab-case,
   * none empty, without `+`, `#` or white space.
   * @throws {DeveloperError} `leyyo.mqtt.invalid-topic`.
   */
  assertTopic(topic: string): void;
  /**
   * Checks a filter to subscribe to: a topic where `+` may stand for a whole segment and `#` for
   * the last one.
   * @throws {DeveloperError} `leyyo.mqtt.invalid-filter`.
   */
  assertFilter(filter: string): void;
  /** Whether a topic matches a filter: `+` is one segment, `#` the rest (none included). */
  matches(filter: string, topic: string): boolean;
  /**
   * Fills the `{name}` segments of a template (`devices/{deviceId}/commands`) with the params.
   * @throws {DeveloperError} `leyyo.mqtt.missing-param`, `leyyo.mqtt.invalid-param` for a value
   * that is not one segment, and the checks of `assertTopic`.
   */
  fill(template: string, params?: Readonly<Record<string, string | number>>): string;
}

const DOMAIN = /^[a-z][a-z0-9]*(-[a-z0-9]+)*$/;
// A segment may hold ids (`AB12`, `a1b2-c3`, `42`), so only what breaks MQTT is refused.
// eslint-disable-next-line no-control-regex -- MQTT forbids NUL in topics
const SEGMENT = /^[^\s/+#\u0000]+$/;
const PARAM = /^\{([a-zA-Z][a-zA-Z0-9]*)\}$/;

class MqttTopicImpl implements MqttTopic {
  assertTopic(topic: string): void {
    if (!this._isValid(topic, false)) {
      throw new DeveloperError(
        'leyyo.mqtt.invalid-topic',
        'A topic is <domain>/<segment>/..., the domain in kebab-case, without + or #',
        {
          topic,
          hint: 'A topic names one message: two segments or more, the first a kebab-case domain; + and # are only for filters.',
          fix: "Publish to a full topic like 'devices/{deviceId}/commands' filled with mqttTopic.fill(...); never put + or # or white space in it.",
        },
      );
    }
  }

  assertFilter(filter: string): void {
    if (!this._isValid(filter, true)) {
      throw new DeveloperError(
        'leyyo.mqtt.invalid-filter',
        'A filter is a topic where + stands for one segment and # for the last ones',
        {
          filter,
          hint: 'A filter is a topic where + stands for one whole segment and # only for the last; the domain is kebab-case.',
          fix: "Write it like 'devices/+/telemetry' or 'alerts/#': + and # stand alone in their segment, # only at the end.",
        },
      );
    }
  }

  matches(filter: string, topic: string): boolean {
    const want = filter.split('/');
    const got = topic.split('/');
    for (const [index, segment] of want.entries()) {
      if (segment === '#') {
        return true;
      }
      if (index >= got.length || (segment !== '+' && segment !== got[index])) {
        return false;
      }
    }
    return want.length === got.length;
  }

  fill(template: string, params: Readonly<Record<string, string | number>> = {}): string {
    const topic = template
      .split('/')
      .map((segment) => {
        const name = PARAM.exec(segment)?.[1];
        if (name === undefined) {
          return segment;
        }
        const value = params[name];
        if (value === undefined) {
          throw new DeveloperError(
            'leyyo.mqtt.missing-param',
            `The topic ${template} needs the param {${name}}`,
            {
              template,
              param: name,
              hint: 'Every {name} segment of a topic template is filled from the params of the call.',
              fix: `Pass the value: { params: { ${name}: ... } } on the publisher method, or mqttTopic.fill(template, { ${name}: ... }).`,
            },
          );
        }
        const text = String(value);
        if (!SEGMENT.test(text)) {
          throw new DeveloperError(
            'leyyo.mqtt.invalid-param',
            `The param {${name}} of the topic ${template} is not one segment`,
            {
              template,
              param: name,
              hint: 'A param fills one topic segment; a /, +, #, white space or an empty value would change the topic.',
              fix: `Pass a value of one segment for ${name} (an id such as ab12), or split it into several {name} segments of the template.`,
            },
          );
        }
        return text;
      })
      .join('/');
    this.assertTopic(topic);
    return topic;
  }

  private _isValid(value: string, isFilter: boolean): boolean {
    const segments = value.split('/');
    const [domain] = segments;
    if (segments.length < 2 || domain === undefined || !DOMAIN.test(domain)) {
      return false;
    }
    return segments.slice(1).every((segment, index) => {
      if (isFilter && segment === '+') {
        return true;
      }
      if (isFilter && segment === '#') {
        return index === segments.length - 2;
      }
      return SEGMENT.test(segment);
    });
  }
}

/** Topic names and filters of MQTT. */
export const mqttTopic: MqttTopic = new MqttTopicImpl();
