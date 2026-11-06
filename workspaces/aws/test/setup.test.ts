import { afterEach, describe, expect, it } from 'vitest';
import { config, DeveloperError, stereotypes } from '@leyyo/core';
import { MqttUnavailableError, mqtts } from '@leyyo/mqtt';
import { AwsIotMqtt } from '@leyyo/mqtt-aws';

/** Loads the config from the given keys only. */
function load(values: Readonly<Record<string, string>>): void {
  config.load({
    sources: [{ name: 'test', keys: () => Object.keys(values), get: (k) => values[k] }],
  });
}

afterEach(() => {
  mqtts.$testReset();
  config.$testReset();
});

describe('[3.1] setup', () => {
  it('[3.1.1] the client does not exist before connecting; it always has properties', () => {
    const mqtt = AwsIotMqtt.create('early').attach();
    expect(mqtt.isConnected).toBe(false);
    expect(mqtt.hasProperties).toBe(true);
    expect(() => mqtt.native).toThrow(DeveloperError);
  });

  it('[3.1.2] connecting without an endpoint in code or MQTT_AWS_ENDPOINT is a developer error', async () => {
    load({});
    await expect(AwsIotMqtt.create('no-endpoint').attach().connect()).rejects.toThrow(
      expect.objectContaining({ code: 'leyyo.mqtt.aws.missing-endpoint' }),
    );
  });

  it('[3.1.3] a certificate without its key is a developer error', async () => {
    load({
      MQTT_AWS_ENDPOINT: 'abc-ats.iot.eu-central-1.amazonaws.com',
      MQTT_AWS_CERT_PATH: 'c.pem',
    });
    await expect(AwsIotMqtt.create('half-x509').attach().connect()).rejects.toThrow(
      expect.objectContaining({ code: 'leyyo.mqtt.aws.missing-key' }),
    );
  });

  it('[3.1.4] fails when the first attempt fails', async () => {
    const mqtt = AwsIotMqtt.create('refused')
      .aws({ hostName: '127.0.0.1', port: 1, disableMetrics: true })
      .attach();
    await expect(mqtt.connect()).rejects.toThrow(MqttUnavailableError);
    expect(mqtt.isConnected).toBe(false);
  });

  it('[3.1.5] closing a connection that never opened does nothing', async () => {
    await expect(AwsIotMqtt.create('idle').attach().close()).resolves.toBeUndefined();
  });

  it('[3.1.6] an attached AWS IoT connection is an `mqtt:aws-iot`', () => {
    const mqtt = AwsIotMqtt.create('typed').attach();
    expect(stereotypes.of(mqtt)?.kind).toBe('mqtt');
    expect(stereotypes.of(mqtt)?.sub).toBe('aws-iot');
  });
});
