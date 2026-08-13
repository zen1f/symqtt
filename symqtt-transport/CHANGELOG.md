# Changelog

## 0.1.0 - 2026-08-13

### Added

- TCP transport (`std::net`) implementing `symqtt::transport::Transport`
- Optional TLS via rustls: Mozilla roots (`tls` / `tls-rustls`) or system CA store (`tls-rustls-native-certs`)
- Custom CA and client certificates (mTLS)
- TCP builder: connect timeout, read timeout, `TCP_NODELAY`
