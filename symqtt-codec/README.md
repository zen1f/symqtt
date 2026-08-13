# symqtt-codec

MQTT 3.1.1 / 5.0 packet codec. Role-neutral, no async runtime.

Encode and decode packets without a client or broker. `Packet::decode` frames the stream: a partial packet returns `Ok(None)` and consumes nothing.

[<img alt="github" src="https://img.shields.io/badge/github-zen1f/symqtt-8da0cb?style=for-the-badge&labelColor=555555&logo=github" height="20">](https://github.com/zen1f/symqtt)
[<img alt="crates.io" src="https://img.shields.io/crates/v/symqtt-codec.svg?style=for-the-badge&color=fc8d62&logo=rust" height="20">](https://crates.io/crates/symqtt-codec)
[<img alt="docs.rs" src="https://img.shields.io/badge/docs.rs-symqtt--codec-66c2a5?style=for-the-badge&labelColor=555555&logo=docs.rs" height="20">](https://docs.rs/symqtt-codec)
[<img alt="build status" src="https://img.shields.io/github/actions/workflow/status/zen1f/symqtt/ci.yml?branch=main&style=for-the-badge" height="20">](https://github.com/zen1f/symqtt/actions?query=branch%3Amain)

## Usage

```toml
[dependencies]
symqtt-codec = "0.1"
bytes = "1"
```

```rust
use bytes::BytesMut;
use symqtt_codec::v3::{Packet, Subscribe, SubscribeFilter};
use symqtt_codec::QoS;

let mut wire = BytesMut::new();
Packet::Subscribe(Subscribe {
    pkid: 1,
    filters: vec![SubscribeFilter { topic: "a/b".to_owned(), qos: QoS::AtLeastOnce }],
})
.encode(&mut wire)?;

let packet = Packet::decode(&mut wire)?.expect("a whole packet");
# Ok::<(), Box<dyn std::error::Error>>(())
```

- [`v3`](https://docs.rs/symqtt-codec/latest/symqtt_codec/v3/) — MQTT 3.1.1
- [`v5`](https://docs.rs/symqtt-codec/latest/symqtt_codec/v5/) — MQTT 5.0 (properties, reason codes)

## License

Licensed under [Apache License, Version 2.0](../LICENSE).
