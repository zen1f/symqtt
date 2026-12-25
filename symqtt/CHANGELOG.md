# Changelog

## 0.1.2 - 2026-12-25

### Changed

- v3 / v5: a transport read error ends the connection with `Error::Io` (passed to `InboundHandler::on_disconnect`) instead of `Error::Disconnected`; EOF still reports `Disconnected`
- v3 / v5: `Client::connect` returns the error that stopped the read thread before CONNACK, such as a TLS alert when the server rejects the client certificate, instead of `Error::Timeout`; when the connection closes before CONNACK it returns `Error::Disconnected` without waiting for `connect_timeout`

### Fixed

- v5: a PUBLISH that failed before reaching the transport (`PacketTooLarge`, `WindowFull`) left its new topic alias marked as known, so the next PUBLISH on that topic sent the alias with an empty topic and the server disconnected with Protocol Error; an alias now counts as registered only after a PUBLISH carrying it with the full topic was written
- v5: threads publishing to the same new topic concurrently could write an empty-topic PUBLISH before the one registering its alias
- v5: assigning outbound topic alias 65535 overflowed the alias counter

## 0.1.1 - 2026-08-14

### Changed

- v5: shorten background thread names to `m5-r-{client_id}` and `m5-ka-{client_id}` so they fit typical 15-character OS thread name limits

### Fixed

- v5: store inflight PUBLISH with the original topic and no topic alias, so reconnect retransmission does not replay a stale alias after the connection mapping is reset

## 0.1.0 - 2026-08-13

### Added

- Blocking MQTT 3.1.1 / 5.0 client (`Send + Sync`; unique connection owner), no async runtime
- Caller-thread writes; dedicated read thread and optional keepalive (PINGREQ) thread
- QoS 0 / 1 / 2; `Session` survives reconnect and retransmits inflight with DUP=1
- Last Will; pluggable `Transport` (`split` into independent read/write halves)
- MQTT 5.0: CONNACK server properties, topic alias, enhanced authentication (`AuthHandler`), reason codes, DISCONNECT with reason code
- v5 ACK tokens complete as `Ok` even when the broker rejects the request; call `ReasonCode::is_success` on the returned code(s)
- Examples live in the workspace `examples/` crate (`symqtt-examples`, not published)
