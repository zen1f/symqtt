//! TLS transport implementation for symqtt
//!
//! Provides [`TlsTransport`] which wraps a TCP stream in a TLS session,
//! implementing [`Transport`](symqtt::transport::Transport) via rustls's
//! native read/write split (full-duplex capable).
//!
//! Feature flags:
//! - `tls-rustls` — pure Rust via rustls + webpki roots (default)
//! - `tls-rustls-native-certs` — rustls with platform CA store

use std::io;
use std::path::PathBuf;

mod rustls;

pub use rustls::TlsTransport;

/// PEM certificate/key source — file path or in-memory bytes
///
/// Supports certificate chains: a single PEM source may contain
/// multiple concatenated certificates (e.g. root + intermediate CAs).
pub enum Cert {
    /// Read from a filesystem path
    File(PathBuf),
    /// Provide PEM bytes directly in memory
    Bytes(Vec<u8>),
}

impl Cert {
    /// Read the raw PEM bytes from this source
    ///
    /// # Errors
    ///
    /// Returns [`io::Error`] if the file path does not exist or lacks read permission.
    pub fn read(&self) -> io::Result<Vec<u8>> {
        match self {
            Cert::File(path) => std::fs::read(path),
            Cert::Bytes(bytes) => Ok(bytes.clone()),
        }
    }
}

/// Client certificate and private key for mutual TLS authentication
pub struct ClientAuth {
    /// Client certificate chain in PEM format
    pub cert: Cert,
    /// Private key corresponding to the client certificate
    pub key: Cert,
}

/// TLS connection configuration
pub struct TlsConfig {
    /// Server name used for SNI and certificate verification
    pub server_name: String,
    /// Custom CA certificate chain (overrides the default root store when set).
    /// A single PEM source may contain multiple certificates.
    pub ca: Option<Cert>,
    /// Client certificate for mutual TLS (optional)
    pub client_auth: Option<ClientAuth>,
    /// Skip server certificate verification (DANGEROUS, testing only)
    pub danger_skip_verify: bool,
}
