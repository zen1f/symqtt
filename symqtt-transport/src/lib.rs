//! TCP and TLS transports for [`symqtt`].
//!
//! Implements [`Transport`](symqtt::transport::Transport). Enable `tcp` (default)
//! and `tls` / `tls-rustls` / `tls-rustls-native-certs` as needed.

#![cfg_attr(docsrs, feature(doc_cfg))]

#[cfg(feature = "tcp")]
pub mod tcp;

#[cfg(feature = "__rustls")]
pub mod tls;
