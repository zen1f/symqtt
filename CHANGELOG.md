# Changelog

Repository timeline. Crate versions are recorded in each crate's changelog.

[中文](CHANGELOG_CN.md)

- [symqtt](symqtt/CHANGELOG.md)
- [symqtt-codec](symqtt-codec/CHANGELOG.md)
- [symqtt-transport](symqtt-transport/CHANGELOG.md)

## 2026-12-25

- `symqtt` 0.1.2: v5 topic alias is treated as registered only after a PUBLISH carrying it with the full topic was written, fixing Protocol Error disconnects after `PacketTooLarge` / `WindowFull` and under concurrent first use of a topic
- `symqtt` 0.1.2: v5 outbound topic alias counter no longer overflows at alias 65535
- `symqtt` 0.1.2: read-thread I/O errors reach `on_disconnect` as `Error::Io`; `Client::connect` returns the real error (e.g. a TLS alert) instead of `Error::Timeout` when the connection fails before CONNACK
- `symqtt-transport` 0.2.0 (breaking): `TlsConfig.ca` / `ClientAuth` take `CertificateDer` / `PrivateKeyDer` instead of `Cert`; `ClientAuth.cert` renamed to `cert_chain`; `rustls-pemfile` dependency dropped
- `symqtt-transport` 0.2.0: TLS read half no longer drops the connection with `received plaintext buffer full` under heavy inbound traffic
- `symqtt-transport` 0.2.0: TLS builder with connect timeout covering the TCP connect and the handshake, `TCP_NODELAY`
- `symqtt-transport` 0.2.0: TLS handshake errors keep their original `io::ErrorKind`
- `symqtt-transport` 0.2.0: TLS client config uses the installed process-level provider, falling back to aws-lc-rs instead of panicking

## 2026-08-14

- `symqtt` 0.1.1: v5 inflight retransmission no longer reuses topic aliases from the previous connection
- `symqtt` 0.1.1: v5 background threads renamed to `m5-r-{client_id}` / `m5-ka-{client_id}`

## 2026-08-13

- Initial public workspace: `symqtt`, `symqtt-codec`, `symqtt-transport` (each `0.1.0`)
- Crates versioned independently
- MSRV 1.85.0, edition 2024, Apache-2.0
- GitHub Actions CI: `cargo test` / `clippy` (stable + MSRV), `cargo doc`
- Workspace README plus per-crate READMEs
- Examples live in unpublished `symqtt-examples` (`examples/`) so `symqtt` can publish without a crates.io cycle on `symqtt-transport`
