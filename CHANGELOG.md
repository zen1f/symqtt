# Changelog

Repository timeline. Crate versions are recorded in each crate's changelog.

[中文](CHANGELOG_CN.md)

- [symqtt](symqtt/CHANGELOG.md)
- [symqtt-codec](symqtt-codec/CHANGELOG.md)
- [symqtt-transport](symqtt-transport/CHANGELOG.md)

## 2026-08-13

- Initial public workspace: `symqtt`, `symqtt-codec`, `symqtt-transport` (each `0.1.0`)
- Crates versioned independently
- MSRV 1.85.0, edition 2024, Apache-2.0
- GitHub Actions CI: `cargo test` / `clippy` (stable + MSRV), `cargo doc`
- Workspace README plus per-crate READMEs
- Examples live in unpublished `symqtt-examples` (`examples/`) so `symqtt` can publish without a crates.io cycle on `symqtt-transport`
