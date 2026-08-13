# Changelog

## 0.1.0 - 2026-08-13

### Added

- Blocking MQTT 3.1.1 / 5.0 client (`Send + Sync`; unique connection owner), no async runtime
- Caller-thread writes; dedicated read thread and optional keepalive (PINGREQ) thread
- QoS 0 / 1 / 2; `Session` survives reconnect and retransmits inflight with DUP=1
- Last Will; pluggable `Transport` (`split` into independent read/write halves)
- MQTT 5.0: CONNACK server properties, topic alias, enhanced authentication (`AuthHandler`), reason codes, DISCONNECT with reason code
- v5 ACK tokens complete as `Ok` even when the broker rejects the request; call `ReasonCode::is_success` on the returned code(s)
- Examples live in the workspace `examples/` crate (`symqtt-examples`, not published)
