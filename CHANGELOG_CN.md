# Changelog

仓库时间线。各 crate 的版本号记在各自的 changelog 里。

[English](CHANGELOG.md)

- [symqtt](symqtt/CHANGELOG.md)
- [symqtt-codec](symqtt-codec/CHANGELOG.md)
- [symqtt-transport](symqtt-transport/CHANGELOG.md)

## 2026-12-25

- `symqtt` 0.1.2：v5 topic alias 只有在带完整 topic 和 alias 的 PUBLISH 写出后才算已登记，修复 `PacketTooLarge` / `WindowFull` 之后以及多线程首次发送同一 topic 时被 broker 以 Protocol Error 断开的问题
- `symqtt` 0.1.2：v5 出站 topic alias 计数器分配到 65535 时不再溢出
- `symqtt` 0.1.2：读线程的 I/O 错误以 `Error::Io` 传给 `on_disconnect`；CONNACK 之前连接失败时，`Client::connect` 返回真实错误（如 TLS alert），不再返回 `Error::Timeout`
- `symqtt-transport` 0.2.0（不兼容）：`TlsConfig.ca` / `ClientAuth` 改用 `CertificateDer` / `PrivateKeyDer`，移除 `Cert`；`ClientAuth.cert` 改名为 `cert_chain`；去掉 `rustls-pemfile` 依赖
- `symqtt-transport` 0.2.0：入站流量大时，TLS 读半连接不再报 `received plaintext buffer full` 断开
- `symqtt-transport` 0.2.0：新增 TLS builder，连接超时覆盖 TCP 建连和握手，支持 `TCP_NODELAY`
- `symqtt-transport` 0.2.0：TLS 握手错误保留原始的 `io::ErrorKind`
- `symqtt-transport` 0.2.0：TLS 客户端配置优先用应用安装的进程级 provider，没装时用 aws-lc-rs，不再 panic

## 2026-08-14

- `symqtt` 0.1.1：修复 v5 inflight 重传使用上一连接的 topic alias 问题
- `symqtt` 0.1.1：v5 后台线程改名为 `m5-r-{client_id}` / `m5-ka-{client_id}`

## 2026-08-13

- 首次公开 workspace：`symqtt`、`symqtt-codec`、`symqtt-transport`（均为 `0.1.0`）
- Crate 独立 version
- MSRV 1.85.0，edition 2024，Apache-2.0
- GitHub Actions CI：`cargo test` / `clippy`（stable + MSRV）、`cargo doc`
- Workspace README 与各 crate 独立 README
- 示例放在不发布的 `symqtt-examples`（`examples/`），避免 `symqtt` 发布时与 `symqtt-transport` 形成 crates.io 依赖环
