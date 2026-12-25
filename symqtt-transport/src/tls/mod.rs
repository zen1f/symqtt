//! TLS transport implementation for symqtt
//!
//! Provides [`TlsTransport`] which wraps a TCP stream in a TLS session,
//! implementing [`Transport`](symqtt::transport::Transport) via rustls's
//! native read/write split (full-duplex capable).
//!
//! Feature flags:
//! - `tls-rustls` — pure Rust via rustls + webpki roots (default)
//! - `tls-rustls-native-certs` — rustls with platform CA store
//!
//! Certificates and private keys are passed as DER ([`CertificateDer`], [`PrivateKeyDer`]).
//! [`PemObject`] loads them from PEM files or bytes; DER bytes convert with `From` / `TryFrom`.
//!
//! # Example
//!
//! ```no_run
//! use symqtt_transport::tls::{CertificateDer, ClientAuth, PemObject, PrivateKeyDer, TlsConfig};
//!
//! # fn main() -> Result<(), Box<dyn std::error::Error>> {
//! let ca = CertificateDer::pem_file_iter("ca.pem")?.collect::<Result<Vec<_>, _>>()?;
//! let client_auth = ClientAuth {
//!     cert_chain: CertificateDer::pem_file_iter("client.pem")?.collect::<Result<Vec<_>, _>>()?,
//!     key: PrivateKeyDer::from_pem_file("client-key.pem")?,
//! };
//! let config = TlsConfig {
//!     server_name: "broker.example.com".to_string(),
//!     ca: Some(ca),
//!     client_auth: Some(client_auth),
//!     danger_skip_verify: false,
//! };
//! # Ok(())
//! # }
//! ```

mod rustls;

pub use rustls::{TlsTransport, TlsTransportBuilder};
pub use rustls_pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject};

/// Client certificate chain and private key for mutual TLS authentication
pub struct ClientAuth {
    /// Client certificate chain, leaf certificate first
    pub cert_chain: Vec<CertificateDer<'static>>,
    /// Private key corresponding to the leaf certificate
    pub key: PrivateKeyDer<'static>,
}

/// TLS connection configuration
pub struct TlsConfig {
    /// Server name used for SNI and certificate verification
    pub server_name: String,
    /// Custom CA certificates (overrides the default root store when set)
    pub ca: Option<Vec<CertificateDer<'static>>>,
    /// Client certificate for mutual TLS (optional)
    pub client_auth: Option<ClientAuth>,
    /// Skip server certificate verification (DANGEROUS, testing only)
    pub danger_skip_verify: bool,
}
