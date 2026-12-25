# symqtt-transport

TCP and TLS for [`symqtt`](https://crates.io/crates/symqtt).

Implements [`Transport`](https://docs.rs/symqtt/latest/symqtt/transport/trait.Transport.html).

[<img alt="github" src="https://img.shields.io/badge/github-zen1f/symqtt-8da0cb?style=for-the-badge&labelColor=555555&logo=github" height="20">](https://github.com/zen1f/symqtt)
[<img alt="crates.io" src="https://img.shields.io/crates/v/symqtt-transport.svg?style=for-the-badge&color=fc8d62&logo=rust" height="20">](https://crates.io/crates/symqtt-transport)
[<img alt="docs.rs" src="https://img.shields.io/badge/docs.rs-symqtt--transport-66c2a5?style=for-the-badge&labelColor=555555&logo=docs.rs" height="20">](https://docs.rs/symqtt-transport)
[<img alt="build status" src="https://img.shields.io/github/actions/workflow/status/zen1f/symqtt/ci.yml?branch=main&style=for-the-badge" height="20">](https://github.com/zen1f/symqtt/actions?query=branch%3Amain)

## TCP

```toml
[dependencies]
symqtt-transport = "0.2"
```

```rust
use symqtt_transport::tcp::TcpTransport;

let transport = TcpTransport::builder("127.0.0.1:1883")
    .connect()
    .expect("tcp connect failed");
```

## TLS

| Feature | Description |
|---------|-------------|
| `tcp` (default) | `std::net` TCP |
| `tls` (or `tls-rustls`) | rustls + Mozilla roots |
| `tls-rustls-native-certs` | rustls + system CA store |

```toml
[dependencies]
symqtt-transport = { version = "0.2", features = ["tls"] }
```

```rust
use std::time::Duration;

use symqtt_transport::tls::{TlsConfig, TlsTransport};

let config = TlsConfig {
    server_name: "broker.example.com".to_string(),
    ca: None,
    client_auth: None,
    danger_skip_verify: false,
};
let transport = TlsTransport::builder("broker.example.com:8883", config)
    .connect_timeout(Duration::from_secs(5))
    .nodelay(true)
    .connect()
    .expect("tls connect failed");
```

Custom CA and client certificates (mTLS) are supported.

## License

Licensed under [Apache License, Version 2.0](../LICENSE).
