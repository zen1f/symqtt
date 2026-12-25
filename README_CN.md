# symqtt

**Rust 同步 MQTT 客户端 — 纯阻塞 API，无需异步运行时。**

[<img alt="github" src="https://img.shields.io/badge/github-zen1f/symqtt-8da0cb?style=for-the-badge&labelColor=555555&logo=github" height="20">](https://github.com/zen1f/symqtt)
[<img alt="crates.io" src="https://img.shields.io/crates/v/symqtt.svg?style=for-the-badge&color=fc8d62&logo=rust" height="20">](https://crates.io/crates/symqtt)
[<img alt="docs.rs" src="https://img.shields.io/badge/docs.rs-symqtt-66c2a5?style=for-the-badge&labelColor=555555&logo=docs.rs" height="20">](https://docs.rs/symqtt)
[<img alt="build status" src="https://img.shields.io/github/actions/workflow/status/zen1f/symqtt/ci.yml?branch=main&style=for-the-badge" height="20">](https://github.com/zen1f/symqtt/actions?query=branch%3Amain)

[English](README.md)

## symqtt 特性

大多数 Rust MQTT 客户端（rumqttc、paho-mqtt-rust 等）依赖异步运行时或 C 绑定回调。对于异步应用没问题，但当你的项目本身是同步的——嵌入式服务、CLI 工具、遗留代码库，或者你只是不想引入异步运行时——这些方案就多余了。

**symqtt** 采用不同路线：

- **纯阻塞 I/O** — 没有 Tokio，没有 async-std，没有隐藏运行时。调用 `publish()` 就阻塞直到写入完成。
- **天然线程安全** — `Client` 实现了 `Send + Sync`。跨线程共享请用 `Arc<Client>`。
- **资源可预测** — 每个连接固定 2-3 个 OS 线程，没有任务调度器，没有执行器开销。
- **依赖极少** — 核心 crate 仅依赖 `bytes`、`log`、`smallvec`、`thiserror`。

如果你的应用已经使用 Tokio 并受益于异步，请用 rumqttc。但如果你想要没有异步负担的 MQTT，symqtt 就是为你打造的。

## 横向对比

| | symqtt | rumqttc | paho-mqtt-rust |
|---|---|---|---|
| 运行时 | 无（OS 线程） | Tokio | C 库 (paho.mqtt.c) |
| API 风格 | 阻塞 | 异步 / 轮询 | 回调 + 异步包装 |
| 线程安全 | `Send + Sync` | `Send + Clone` | `Send + Sync` |
| MQTT 版本 | 3.1.1, 5.0 | 3.1.1, 5.0 | 3.1, 3.1.1, 5.0 |
| TLS | rustls（纯 Rust） | rustls / native-tls | OpenSSL |
| 适用场景 | 同步应用、CLI、嵌入式 | 异步服务 | 跨语言项目 |

## 线程模型

- **调用者线程**：编码并写入。并发调用由内部 mutex 串行化。
- **读线程**：解码入站数据包，完成 ACK Token，调用 `InboundHandler`。
- **心跳线程**：空闲时发 PINGREQ；PINGRESP 超时则断开连接。

## 特性

- 完整支持 MQTT 3.1.1 和 MQTT 5.0 协议
- QoS 0、1、2 完整消息流
- 基于 rustls 的 TLS（纯 Rust，无 OpenSSL）
- Session 跨连接持久化，断线后自动重传 inflight 消息
- MQTT 5.0：Topic Alias、增强认证、Reason Code、服务端属性协商
- 遗嘱消息（LWT）
- `#![forbid(unsafe_code)]`

## Crate 组成

| Crate | 说明 |
|-------|------|
| [`symqtt`](https://crates.io/crates/symqtt) | 核心客户端库（连接、发布、订阅、会话管理） |
| [`symqtt-codec`](https://crates.io/crates/symqtt-codec) | MQTT 协议编解码（v3.1.1 和 v5.0） |
| [`symqtt-transport`](https://crates.io/crates/symqtt-transport) | 传输层实现（TCP、TLS） |

## 快速开始

```toml
[dependencies]
symqtt = "0.1"
symqtt-transport = "0.2"
bytes = "1"
```

### 最小示例（MQTT 3.1.1）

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

### MQTT 5.0 差异

```rust
use symqtt::v5::{Client, ConnectOptions, PublishMessage, QoS, ReasonCode, SubscribeFilter, Session};

// v5 使用 SubscribeFilter，支持每个订阅单独配置
client.subscribe(&[SubscribeFilter::new("events/#", QoS::ExactlyOnce)], None, None)?;

// v5 支持消息属性
let msg = PublishMessage::new("events/alert", Bytes::from("fire"))
    .qos(QoS::AtLeastOnce)
    .message_expiry_interval(Duration::from_secs(60));

// v5 断连携带 Reason Code
client.disconnect(ReasonCode::Success, Some(Duration::from_secs(5)));
```

完整示例参见 [`examples/v3/`](examples/v3/) 和 [`examples/v5/`](examples/v5/)（`cargo run -p symqtt-examples --example v3-pub-sub`）。

## TLS

```toml
[dependencies]
symqtt-transport = { version = "0.2", features = ["tls"] }
```

| Feature | 说明 |
|---------|------|
| `tls`（或 `tls-rustls`） | 使用 Mozilla 根证书的 TLS |
| `tls-rustls-native-certs` | 使用系统原生 CA 证书的 TLS |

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

也支持自定义 CA 证书和客户端证书（mTLS）——参见 [TLS 示例](examples/v3/tls.rs)。

## 断线重连

`Session` 独立于 `Client`。连接断开时，inflight 的 QoS 1/2 消息保留在 Session 中。将同一个 Session 传入新 Client 即可恢复：

```rust
let session = Session::new();

loop {
    let transport = TcpTransport::builder("127.0.0.1:1883")
        .connect().expect("tcp connect failed");
    let client = Client::connect(opts.clone(), handler.clone(), session.clone(), transport)
        .expect("mqtt connect failed");

    // ... 使用 client ...
    // 断连后回到循环重连，inflight 消息自动以 DUP=1 重传

    std::thread::sleep(Duration::from_secs(5));
}
```

## 自定义 Transport

传输层由一个简单的 trait 定义：

```rust
pub trait Transport: Send + 'static {
    type Read: io::Read + Send + 'static;
    type Write: io::Write + WriteTimeout + Send + 'static;

    fn split(self) -> (Self::Read, Self::Write);
}
```

实现它即可接入 Unix socket、串口、WebSocket 隧道等任何字节流传输。核心约束是 `split()` — transport 必须能拆分为独立的读写半部以支持并发操作。

## 日志

symqtt 使用 [`log`](https://docs.rs/log) crate，默认不输出——由你选择日志后端。

```bash
RUST_LOG=symqtt=debug cargo run    # 数据包级别活动
RUST_LOG=symqtt=trace cargo run    # 线路级别细节
```

## 性能

symqtt 追求可预测的延迟而非极限吞吐：

- **零拷贝解码**：入站数据包通过 `Bytes` 直接引用读缓冲区，无逐消息分配
- **SmallVec 优化**：Topic filter 和订阅列表在典型大小内避免堆分配
- **无内部队列**：发布背压即时生效——调用者阻塞，内存不会无界增长
- **热路径最小分配**：出站编码直接写入 transport 缓冲区

对于需要数千并发连接的高吞吐场景，异步客户端（rumqttc）可能更合适，因为它能在更少的 OS 线程上多路复用连接。

## 设计目标

| 目标 | 取舍 |
|------|------|
| **无异步运行时** | 无法在同一线程中将 MQTT I/O 与其他异步任务交错 |
| **调用者线程阻塞写入** | 调用者阻塞直到字节写入 TCP 缓冲区；无内部背压队列 |
| **最小化分配** | `BytesMut` 池化、`SmallVec`；热路径避免 `Box<dyn>` |
| **OS 线程而非绿色线程** | 零调度复杂度 |

## 贡献

欢迎贡献！请：

1. Fork 仓库并创建 feature 分支
2. 确保 `cargo clippy --all-targets --all-features` 无警告
3. 为新功能添加测试（优先 table-driven 风格）
4. 提交 PR 并清晰描述改动内容

## 许可证

基于 [Apache License, Version 2.0](LICENSE) 许可。
