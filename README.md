# symqtt

**Synchronous MQTT client for Rust — blocking API, no async runtime required.**

[<img alt="github" src="https://img.shields.io/badge/github-zen1f/symqtt-8da0cb?style=for-the-badge&labelColor=555555&logo=github" height="20">](https://github.com/zen1f/symqtt)
[<img alt="crates.io" src="https://img.shields.io/crates/v/symqtt.svg?style=for-the-badge&color=fc8d62&logo=rust" height="20">](https://crates.io/crates/symqtt)
[<img alt="docs.rs" src="https://img.shields.io/badge/docs.rs-symqtt-66c2a5?style=for-the-badge&labelColor=555555&logo=docs.rs" height="20">](https://docs.rs/symqtt)
[<img alt="build status" src="https://img.shields.io/github/actions/workflow/status/zen1f/symqtt/ci.yml?branch=main&style=for-the-badge" height="20">](https://github.com/zen1f/symqtt/actions?query=branch%3Amain)

[中文文档](README_CN.md)

## Why symqtt?

Most Rust MQTT clients (rumqttc, mqtt-endpoint-tokio, paho-mqtt-rust, etc.) are built on top of async runtimes like Tokio or require callback-heavy C bindings. This works well for async applications, but adds unnecessary complexity when your project is synchronous — embedded services, CLI tools, legacy codebases, or anywhere you simply don't want an async runtime in your dependency tree.

**symqtt** takes a different approach:

- **Pure blocking I/O** — no Tokio, no async-std, no hidden runtime. Your thread calls `publish()`, it blocks until the write completes.
- **Thread-safe by design** — `Client` is `Send + Sync`. Share it across threads with `Arc<Client>`.
- **Predictable resource usage** — exactly 2-3 OS threads per connection. No task schedulers, no executor overhead.
- **Minimal dependencies** — core crate depends only on `bytes`, `log`, `smallvec`, and `thiserror`.

If your application already uses Tokio and benefits from async, use rumqttc — it's excellent. But if you want MQTT without the async tax, symqtt is built for you.

## Comparison

| | symqtt | rumqttc | paho-mqtt-rust |
|---|---|---|---|
| Runtime | None (OS threads) | Tokio | C library (paho.mqtt.c) |
| API style | Blocking | Async / polling | Callback + async wrapper |
| Thread safety | `Send + Sync` | `Send + Clone` | `Send + Sync` |
| MQTT versions | 3.1.1, 5.0 | 3.1.1, 5.0 | 3.1, 3.1.1, 5.0 |
| TLS | rustls (pure Rust) | rustls / native-tls | OpenSSL |
| Best for | Sync apps, CLI, embedded | Async services | Cross-language projects |

## Thread model

- **Caller thread(s)**: encode and write. Concurrent calls are serialized by an internal mutex.
- **Read thread**: decode inbound packets, complete ACK tokens, invoke `InboundHandler`.
- **Keepalive thread**: PINGREQ when idle; drop the connection if PINGRESP times out.

## Features

- MQTT 3.1.1 and MQTT 5.0 full protocol support
- QoS 0, 1, and 2 with complete packet flow
- TLS via rustls (pure Rust, no OpenSSL)
- Session persistence with automatic inflight retransmission on reconnect
- MQTT 5.0: Topic Alias, Enhanced Authentication, Reason Codes, Server Properties
- Last Will and Testament (LWT)
- `#![forbid(unsafe_code)]`

## Crate Structure

| Crate | Description |
|-------|-------------|
| [`symqtt`](https://crates.io/crates/symqtt) | Core client library (connect, publish, subscribe, session management) |
| [`symqtt-codec`](https://crates.io/crates/symqtt-codec) | MQTT protocol encoding/decoding (v3.1.1 and v5.0) |
| [`symqtt-transport`](https://crates.io/crates/symqtt-transport) | Transport layer (TCP, TLS) |

## Quick Start

```toml
[dependencies]
symqtt = "0.1"
symqtt-transport = "0.2"
bytes = "1"
```

### Minimal Example (MQTT 3.1.1)

```rust
use std::time::Duration;
use bytes::Bytes;
use symqtt::v3::{Client, ConnectOptions, InboundHandler, Publish, PublishMessage, QoS, Session};
use symqtt_transport::tcp::TcpTransport;

struct Handler;

impl InboundHandler for Handler {
    fn on_publish(&self, msg: &Publish) {
        println!("topic={} payload={:?}", msg.topic, msg.payload);
    }
}

fn main() {
    let opts = ConnectOptions {
        client_id: "my-client".to_string(),
        clean_session: true,
        keep_alive: Duration::from_secs(30),
        will: None,
        username: None,
        password: None,
        connect_timeout: Some(Duration::from_secs(5)),
        ping_timeout: None,
    };

    let session = Session::new();
    let transport = TcpTransport::builder("127.0.0.1:1883")
        .connect().expect("tcp connect failed");
    let client = Client::connect(opts, Handler, session, transport)
        .expect("mqtt connect failed");

    client.subscribe(&[("sensor/#", QoS::AtLeastOnce)], None).unwrap()
        .wait_timeout(Duration::from_secs(5)).unwrap();

    let msg = PublishMessage::new("sensor/temp", Bytes::from("25.3"))
        .qos(QoS::AtLeastOnce);
    if let Some(token) = client.publish(&msg).unwrap() {
        token.wait_timeout(Duration::from_secs(5)).unwrap();
    }

    client.disconnect(Some(Duration::from_secs(5)));
}
```

### MQTT 5.0 Differences

```rust
use symqtt::v5::{Client, ConnectOptions, PublishMessage, QoS, ReasonCode, SubscribeFilter, Session};

// v5 uses SubscribeFilter with per-subscription options
client.subscribe(&[SubscribeFilter::new("events/#", QoS::ExactlyOnce)], None, None)?;

// v5 supports message properties
let msg = PublishMessage::new("events/alert", Bytes::from("fire"))
    .qos(QoS::AtLeastOnce)
    .message_expiry_interval(Duration::from_secs(60));

// v5 disconnect carries a reason code
client.disconnect(ReasonCode::Success, Some(Duration::from_secs(5)));
```

For complete examples, see [`examples/v3/`](examples/v3/) and [`examples/v5/`](examples/v5/) (`cargo run -p symqtt-examples --example v3-pub-sub`).

## TLS

```toml
[dependencies]
symqtt-transport = { version = "0.2", features = ["tls"] }
```

| Feature | Description |
|---------|-------------|
| `tls` (or `tls-rustls`) | TLS with Mozilla's root certificates |
| `tls-rustls-native-certs` | TLS with system native CA certificates |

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

Custom CA and client certificates (mTLS) are supported — see the [TLS example](examples/v3/tls.rs).

## Reconnection

`Session` is independent of `Client`. When a connection drops, inflight QoS 1/2 messages remain in the session. Pass the same session to a new client to resume:

```rust
let session = Session::new();

loop {
    let transport = TcpTransport::builder("127.0.0.1:1883")
        .connect().expect("tcp connect failed");
    let client = Client::connect(opts.clone(), handler.clone(), session.clone(), transport)
        .expect("mqtt connect failed");

    // ... use client ...
    // On disconnect, loop back — inflight messages retransmit with DUP=1

    std::thread::sleep(Duration::from_secs(5));
}
```

## Custom Transport

The transport layer is defined by a simple trait:

```rust
pub trait Transport: Send + 'static {
    type Read: io::Read + Send + 'static;
    type Write: io::Write + WriteTimeout + Send + 'static;

    fn split(self) -> (Self::Read, Self::Write);
}
```

Implement it to plug in Unix sockets, serial ports, WebSocket tunnels, or any byte-stream transport. The key requirement is `split()` — the transport must separate into independent read/write halves for concurrent operation.

See the [pub/sub example](examples/v3/pub_sub.rs) or the full [Transport trait](symqtt-transport/src/lib.rs) definition.

## Logging

symqtt uses the [`log`](https://docs.rs/log) crate. No output by default — you choose the backend.

```bash
RUST_LOG=symqtt=debug cargo run    # packet-level activity
RUST_LOG=symqtt=trace cargo run    # wire-level detail
```

## Performance

symqtt is designed for predictable latency rather than maximum throughput:

- **Zero-copy decode**: Inbound packets reference the read buffer directly via `Bytes` — no allocation per message
- **SmallVec for collections**: Topic filters and subscription lists avoid heap allocation for typical sizes
- **No internal queue**: Publish backpressure is immediate — the caller blocks, memory cannot grow unbounded
- **Minimal allocations on hot path**: Outbound encoding writes directly to transport buffer

For throughput-critical scenarios with thousands of concurrent connections, an async client (rumqttc) may be more appropriate due to its ability to multiplex connections on fewer OS threads.

## Design Goals

| Goal | Tradeoff                                                                 |
|------|--------------------------------------------------------------------------|
| **No async runtime** | Cannot interleave MQTT I/O with other async tasks in the same thread     |
| **Blocking writes on caller thread** | Caller blocks until bytes hit TCP buffer; no internal backpressure queue |
| **Minimal allocation** | `BytesMut` pooling, `SmallVec`; avoids `Box<dyn>` in hot paths           |
| **OS threads over green threads** | Zero scheduling complexity                                               |

## Contributing

Contributions are welcome! Please:

1. Fork the repository and create a feature branch
2. Ensure `cargo clippy --all-targets --all-features` passes with no warnings
3. Add tests for new functionality (table-driven style preferred)
4. Open a pull request with a clear description of the change

## License

Licensed under [Apache License, Version 2.0](LICENSE).
