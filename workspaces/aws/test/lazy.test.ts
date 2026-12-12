import { afterEach, describe, test, vi } from 'vitest';
import { strict as assert } from 'node:assert';
import { config, connections, testResets } from '@leyyo/core';
import { testTool } from '@leyyo/core/testing';
import { MqttHost, mqtts } from '@leyyo/mqtt';

/** Whether aws-crt was loaded. */
const loaded = vi.hoisted(() => ({ isLoaded: false }));

// A stand-in of aws-crt that tells when it is loaded.
vi.mock('aws-crt', () => {
  loaded.isLoaded = true;
  class Mqtt5Client {
    readonly isFake = true;
  }
  return { mqtt5: { Mqtt5Client }, iot: {} };
});

afterEach(async () => {
  connections.$testReset();
  mqtts.$testReset();
  config.$testReset();
  await testResets.$testRun();
});

describe('the entries of the AWS driver', () => {
  test('[mqtt-t203] the main entry loads no aws-crt, nor does a start without subscribers; the SDK comes from /sdk; MQTT_AWS_EAGER and _LISTENERS are read from its config', async () => {
    const driver = await import('@leyyo/mqtt-aws');
    assert.equal('awsCrt' in driver, false);
    config.load({
      sources: [
        testTool.source({
          MQTT_AWS_ENDPOINT: 'iot.example.com',
          MQTT_AWS_EAGER: 'false',
          MQTT_AWS_LISTENERS: 'off',
        }),
      ],
    });
    const mqtt = driver.MqttAws.create().configure(driver.MQTT_AWS_CONFIG).attach();
    assert.equal(mqtt.$leyyo.isEager(), false);
    assert.equal(mqtt.$leyyo.isListening(), false);
    const host = new MqttHost();
    await host.connect();
    await host.serve();
    assert.equal(mqtt.isConnected, false);
    assert.equal(loaded.isLoaded, false);
    await host.close();
    const sdk = await import('@leyyo/mqtt-aws/sdk');
    assert.equal(typeof sdk.awsCrt.mqtt5.Mqtt5Client, 'function');
    assert.equal(loaded.isLoaded, true);
  });
});
