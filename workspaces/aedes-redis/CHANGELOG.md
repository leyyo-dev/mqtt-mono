# Changelog

## 2.0.11 (2026-12-28)

a broker clustered on Redis answers a Redis that is away with MqttUnavailableError again; texts of CloudEventsMode; leyyo build and leyyo extract in place of the build chain and leyyo gen (cli-1087)

## 2.0.10 (2026-12-28)

the leyyo files stand in src/leyyo/ and names are FQN.of (fil.2); the system files are the ones every repository shares (tol.3.1); every lint rule of leyyo is on

## 2.0.9 (2026-12-25)

mqtt: acknowledgements, reconnects and suspects hold; outgoing calls end with the message's time

## 2.0.8 (2026-12-24)

mqtt-aedes-redis: the cache connection checks its Sentinel setup itself (cache-ioredis 2.0.31)

## 2.0.7 (2026-12-24)

the clustered embedded broker runs on Redis Sentinel; a SUBSCRIBE of several filters is answered and a connected subscriber loses no QoS 1/2 message that came out of order (mqtt-324)

## 2.0.6 (2026-12-23)

decided items: a clustered broker without Redis is not ready, Sentinel refused; number fields of a secret as text, read limits of the cloud stores; schema registry second round (mqtt-324, app-275, broker-11)

## 2.0.5 (2026-12-23)

embedded broker: no delivery before the CONNACK, a QoS 2 publish repaired, a pod takes messages only when its three Redis connections are ready; the Ollama live suites take turns (mqtt-358, llm-369)

## 2.0.4 (2026-12-23)

tests: suites against real servers record their run with vitestKit.useRealRun (site-33)

## 2.0.3 (2026-12-23)

mqtt: ranges raised for the broker health check

## 2.0.2 (2026-12-23)

mqtt: embedded brokers report health; the clustered broker no longer loses a QoS 2 message or the process while Redis is away (mqtt-324)

## 2.0.1 (2026-12-23)

mqtt: mqtt-aedes-redis needs the mqtt-aedes with AedesCluster

## 2.0.0 (2026-12-23)

mqtt: mqtt-aedes-redis lets several pods share the embedded broker's sessions, retained messages and deliveries through Redis (mqtt-5)
