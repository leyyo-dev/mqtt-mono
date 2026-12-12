# Changelog

## 2.0.62 (2026-12-12)

mqtt: subscribers subscribe in @OnServe, a persistent session opens there (common-1774)

## 2.0.61 (2026-12-11)

mqtt: unique suite prefixes, bounded fields

## 2.0.60 (2026-12-10)

mqtt: no 120 s fallback, ignore a late open of an abandoned connection, MqttTimeoutError

## 2.0.59 (2026-12-10)

MQTT: cancel connects and release sockets on shutdown; a plain close waits for handlers
