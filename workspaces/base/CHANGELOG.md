# Changelog

## 2.0.91 (2026-12-30)

test: the hub tests run against MemoryHub of @leyyo/common-testing

## 2.0.90 (2026-12-28)

a broker clustered on Redis answers a Redis that is away with MqttUnavailableError again; texts of CloudEventsMode; leyyo build and leyyo extract in place of the build chain and leyyo gen (cli-1087)

## 2.0.89 (2026-12-28)

the leyyo files stand in src/leyyo/ and names are FQN.of (fil.2); the system files are the ones every repository shares (tol.3.1); every lint rule of leyyo is on

## 2.0.88 (2026-12-26)

docs: the calls of an isolated handler are cut by its timeout, never by a stop

## 2.0.87 (2026-12-25)

an isolated handler is told of a stop and may end its work; only its timeout ends it (core ^2.0.299)

## 2.0.86 (2026-12-25)

mqtt: acknowledgements, reconnects and suspects hold; outgoing calls end with the message's time

## 2.0.84 (2026-12-24)

a hook attached late, tested in the driver suite and for one connection only (mqtt-t379, mqtt-t380)

## 2.0.83 (2026-12-23)

a hook attached late reads the endpoints again from the pool; a reopened connection gives its declared writers again (prd.11)

## 2.0.82 (2026-12-23)

decided items: a clustered broker without Redis is not ready, Sentinel refused; number fields of a secret as text, read limits of the cloud stores; schema registry second round (mqtt-324, app-275, broker-11)

## 2.0.81 (2026-12-23)

mqtt: both hosts use the core's attach watch and await a leftover source; config tests take only their own keys (record-39, mqtt-352)

## 2.0.80 (2026-12-23)

the embedded MQTT broker attached after the host's bootstrap listens, is checked and closed; core pins onAttach of a provider area (record-39)

## 2.0.79 (2026-12-23)

a connection attached after the host's bootstrap is opened, checked and closed by the host, with its decorated classes (record-39)

## 2.0.78 (2026-12-23)

mqtt: embedded brokers report health; the clustered broker no longer loses a QoS 2 message or the process while Redis is away (mqtt-324)

## 2.0.77 (2026-12-23)

mqtt: a publish with a deadline sets the Message Expiry Interval on MQTT 5 (server-441)

## 2.0.76 (2026-12-19)

mqtt: a deadline per message, a late message is not handled (server-441)

## 2.0.75 (2026-12-18)

Move the pool onto core's dataSourcePools (common-1980)

## 2.0.74 (2026-12-17)

Listen part of the contract suite (test-153)

## 2.0.73 (2026-12-17)

Lazy part of the data-source contract suite (test-153)

## 2.0.72 (2026-12-16)

Report subscribers at the health check and add the relay bench

## 2.0.71 (2026-12-16)

The Aedes broker takes MQTT over WebSocket on a port of its own: wsPort (mqtt-3)

## 2.0.70 (2026-12-16)

Errors about a connection carry connection, driver and op (dsr.10.4)

## 2.0.69 (2026-12-16)

CloudEvents 1.0 on MQTT: binary (user properties) and structured, read in both (mqtt-281)

## 2.0.68 (2026-12-16)

MQTT connections named by a DI token or given as they are: mqtts.of, MqttRef (mqtt-8)

## 2.0.67 (2026-12-16)

MqttHost starts its connections with connections.startAll (llm-12)

## 2.0.66 (2026-12-16)

Test the relay's order, raw data and trace in a worker (broker-356)

## 2.0.65 (2026-12-15)

The lines written after a handler carry the trace of the message (broker-347)

## 2.0.64 (2026-12-14)

Name the external standards the code follows with @see tags (common-155)

## 2.0.63 (2026-12-12)

mqtt: @leyyo/core from 2.0.188 for OnServe

## 2.0.62 (2026-12-12)

mqtt: subscribers subscribe in @OnServe, a persistent session opens there (common-1774)

## 2.0.61 (2026-12-11)

mqtt: unique suite prefixes, bounded fields

## 2.0.60 (2026-12-10)

mqtt: no 120 s fallback, ignore a late open of an abandoned connection, MqttTimeoutError

## 2.0.59 (2026-12-10)

MQTT: cancel connects and release sockets on shutdown; a plain close waits for handlers
