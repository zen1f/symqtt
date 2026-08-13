# Changelog

## 0.1.0 - 2026-08-13

### Added

- MQTT 3.1.1 / 5.0 packet encode/decode, role-neutral, no async runtime
- `Packet::decode` frames the stream: a partial packet returns `Ok(None)` and consumes nothing
- Failed `encode` restores `buf` so a partial packet is never left behind
- MQTT 5.0 properties, reason codes, AUTH
- `DecodeError` / `EncodeError` are `non_exhaustive`
