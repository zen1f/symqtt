# Changelog

## 0.2.0 - 2026-12-25

### Added

- TLS builder `TlsTransport::builder(addr, config)`: connect timeout bounding the TCP connect and each socket read/write during the handshake, `TCP_NODELAY`

### Changed

- **Breaking:** `TlsConfig.ca` and `ClientAuth` take DER types re-exported from rustls-pki-types (`CertificateDer`, `PrivateKeyDer`) instead of `Cert`; `ClientAuth.cert` renamed to `cert_chain`. Load PEM with `PemObject` (`CertificateDer::pem_file_iter`, `PrivateKeyDer::from_pem_file`); certificates are no longer re-read from disk on each connect
- Dropped the `rustls-pemfile` dependency
- TLS handshake errors are returned as the original `io::Error` instead of being wrapped as `ErrorKind::Other`, so handshake timeouts surface as `TimedOut` / `WouldBlock`
- TLS client config uses the process-level `CryptoProvider` when the application installed one, otherwise aws-lc-rs (`ClientConfig::builder_with_provider`), so enabling rustls `ring` elsewhere in the dependency graph no longer panics; also clears the rustls 0.23.49 deprecation warning

### Removed

- **Breaking:** `Cert` (`File` / `Bytes`)

### Fixed

- TLS read half failed with `received plaintext buffer full` and dropped the connection when the ciphertext from one TCP read decrypted to more than the rustls 16 KiB plaintext limit; ciphertext is now fed only until plaintext becomes readable, and the rest is kept for the next read
- TLS records produced by the read half (alerts) could reach TCP after records the write half encrypted later
- README TLS example used `TlsTransport::builder(addr)`, which did not exist

## 0.1.0 - 2026-08-13

### Added

- TCP transport (`std::net`) implementing `symqtt::transport::Transport`
- Optional TLS via rustls: Mozilla roots (`tls` / `tls-rustls`) or system CA store (`tls-rustls-native-certs`)
- Custom CA and client certificates (mTLS)
- TCP builder: connect timeout, read timeout, `TCP_NODELAY`
