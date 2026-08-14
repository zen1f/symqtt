# Changelog

仓库时间线。各 crate 的版本号记在各自的 changelog 里。

[English](CHANGELOG.md)

- [symqtt](symqtt/CHANGELOG.md)
- [symqtt-codec](symqtt-codec/CHANGELOG.md)
- [symqtt-transport](symqtt-transport/CHANGELOG.md)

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
