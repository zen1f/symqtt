//! rustls backend for [`TlsTransport`]
//!
//! Architecture: TCP `try_clone` splits the socket into a read fd and a
//! shared write fd. `ClientConnection` is protected by a Mutex for TLS
//! encrypt/decrypt (pure memory ops, very fast). A second Mutex guards the
//! TCP write fd so both halves can safely flush TLS control data (key
//! updates, alerts) without byte interleaving.
//!
//! Lock ordering (must always be respected to avoid deadlock):
//!   1. `conn` lock (TLS state)
//!   2. `tcp_write` lock (TCP write fd)

use std::io::{self, Read, Write};
use std::net::{Shutdown, TcpStream, ToSocketAddrs};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use rustls::pki_types::ServerName;
use rustls::{ClientConfig, ClientConnection, RootCertStore};
use symqtt::transport::{Transport, WriteTimeout};

use super::{Cert, TlsConfig};

type TlsConn = Arc<Mutex<ClientConnection>>;
type TcpWriter = Arc<Mutex<TcpStream>>;

/// TLS transport backed by rustls
///
/// Internally splits a TCP connection via `try_clone` and shares
/// `ClientConnection` through a Mutex. A shared write fd (also behind a
/// Mutex) allows the read half to flush TLS control records (key updates,
/// alerts) without racing with application writes.
pub struct TlsTransport {
    read: TlsReadHalf,
    write: TlsWriteHalf,
}

impl TlsTransport {
    /// Establish a TLS connection to `addr` using the given config
    ///
    /// Performs TCP connect, TLS handshake, then splits into independent
    /// read/write halves. After this call, read and write can proceed
    /// concurrently without blocking each other.
    ///
    /// # Errors
    ///
    /// Returns [`io::Error`] if TCP connection fails.
    ///
    /// Returns [`io::Error`] if TLS handshake fails (certificate verification
    /// failure, protocol version mismatch, etc.).
    ///
    /// Returns [`io::Error`] if certificate or key data is invalid.
    pub fn connect(addr: impl ToSocketAddrs, config: &TlsConfig) -> io::Result<Self> {
        let mut tcp = TcpStream::connect(addr)?;
        let tls_config = build_client_config(config)?;

        // Parse server name for SNI extension
        let server_name = ServerName::try_from(config.server_name.clone())
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?;

        // Create TLS client connection and complete handshake
        let mut conn = ClientConnection::new(Arc::new(tls_config), server_name).map_err(io::Error::other)?;

        conn.complete_io(&mut tcp).map_err(io::Error::other)?;

        let conn = Arc::new(Mutex::new(conn));
        // Clone fd for write half; read half retains the original
        let tcp_write = Arc::new(Mutex::new(tcp.try_clone()?));

        Ok(Self {
            read: TlsReadHalf {
                tcp_read: tcp,
                conn: conn.clone(),
                tcp_write: tcp_write.clone(),
                buf: Vec::with_capacity(256),
            },
            write: TlsWriteHalf {
                conn,
                tcp_write,
                buf: Vec::with_capacity(16384),
            },
        })
    }
}

impl Transport for TlsTransport {
    type Read = TlsReadHalf;
    type Write = TlsWriteHalf;

    fn split(self) -> (Self::Read, Self::Write) {
        (self.read, self.write)
    }
}

/// Read half — owns a TCP read fd, shares TLS state and TCP write fd
pub struct TlsReadHalf {
    tcp_read: TcpStream,
    conn: TlsConn,
    tcp_write: TcpWriter,
    /// Buffered TLS control data pending flush (key update responses, alerts)
    buf: Vec<u8>,
}

impl TlsReadHalf {
    /// Flush buffered control data to TCP (must be called WITHOUT conn lock held)
    fn flush_control(&mut self) -> io::Result<()> {
        if self.buf.is_empty() {
            return Ok(());
        }
        let mut w = self.tcp_write.lock().unwrap();
        w.write_all(&self.buf)?;
        self.buf.clear();
        Ok(())
    }
}

/// Feed ciphertext into TLS engine, process packets, and collect any
/// outbound control records (key update responses, alerts) into `buf`
///
/// # Errors
///
/// Returns [`io::Error`] if the TLS engine fails to process ciphertext
/// (e.g. decryption error, MAC verification failure).
fn feed_and_drain(conn: &mut ClientConnection, data: &[u8], buf: &mut Vec<u8>) -> io::Result<()> {
    let mut remaining = data;
    while !remaining.is_empty() {
        let n = conn.read_tls(&mut remaining)?;
        if n == 0 {
            break;
        }
        conn.process_new_packets()
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
    }
    // Collect control records produced by the engine (e.g. key update response)
    if conn.wants_write() {
        buf.clear();
        while conn.wants_write() {
            conn.write_tls(buf)?;
        }
    }
    Ok(())
}

impl Read for TlsReadHalf {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        loop {
            let mut conn = self.conn.lock().unwrap();

            // Try draining already-decrypted plaintext
            match conn.reader().read(buf) {
                Ok(n) => return Ok(n),
                Err(e) if e.kind() != io::ErrorKind::WouldBlock => return Err(e),
                _ => {}
            }

            // TLS received close_notify — no more data
            if !conn.wants_read() {
                return Ok(0);
            }

            // Release lock before blocking TCP read
            drop(conn);

            let mut tcp_buf = [0u8; 16384];
            let n = self.tcp_read.read(&mut tcp_buf)?;
            if n == 0 {
                return Ok(0);
            }

            // Re-acquire lock, feed ciphertext, decrypt
            let mut conn = self.conn.lock().unwrap();
            feed_and_drain(&mut conn, &tcp_buf[..n], &mut self.buf)?;
            let result = conn.reader().read(buf);
            drop(conn);

            // Flush control data (respects lock ordering: conn released first)
            self.flush_control()?;

            match result {
                Ok(n) => return Ok(n),
                Err(e) if e.kind() != io::ErrorKind::WouldBlock => return Err(e),
                _ => {}
            }
        }
    }
}

/// Write half — shares TLS state and TCP write fd with read half
pub struct TlsWriteHalf {
    conn: TlsConn,
    tcp_write: TcpWriter,
    /// Buffer for encrypted TLS records before batch TCP write
    buf: Vec<u8>,
}

impl Write for TlsWriteHalf {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.buf.clear();

        // Encrypt plaintext through TLS engine, collect ciphertext records
        let mut conn = self.conn.lock().unwrap();
        let n = conn.writer().write(buf)?;
        drain_tls(&mut conn, &mut self.buf)?;
        drop(conn);

        // Batch write ciphertext to TCP
        let mut w = self.tcp_write.lock().unwrap();
        w.write_all(&self.buf)?;
        self.buf.clear();
        Ok(n)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.buf.clear();

        let mut conn = self.conn.lock().unwrap();
        drain_tls(&mut conn, &mut self.buf)?;
        drop(conn);

        let mut w = self.tcp_write.lock().unwrap();
        if !self.buf.is_empty() {
            w.write_all(&self.buf)?;
            self.buf.clear();
        }

        w.flush()
    }
}

impl WriteTimeout for TlsWriteHalf {
    fn set_write_timeout(&self, timeout: Option<Duration>) -> io::Result<()> {
        self.tcp_write.lock().unwrap().set_write_timeout(timeout)
    }

    fn shutdown(&self) -> io::Result<()> {
        let mut buf = Vec::new();
        // Send TLS close_notify to inform the peer of orderly shutdown
        let mut conn = self.conn.lock().unwrap();
        conn.send_close_notify();
        while conn.wants_write() {
            conn.write_tls(&mut buf)?;
        }
        drop(conn);

        let mut w = self.tcp_write.lock().unwrap();
        if !buf.is_empty() {
            let _ = w.write_all(&buf);
        }
        w.shutdown(Shutdown::Both)
    }
}

/// Drain all pending TLS records from the engine into `buf`
///
/// # Errors
///
/// Returns [`io::Error`] if writing TLS records to `buf` fails.
fn drain_tls(conn: &mut ClientConnection, buf: &mut Vec<u8>) -> io::Result<()> {
    while conn.wants_write() {
        conn.write_tls(buf)?;
    }
    Ok(())
}

/// Build a rustls [`ClientConfig`] from user-provided [`TlsConfig`]
///
/// # Errors
///
/// Returns [`io::Error`] if CA certificate reading or parsing fails.
///
/// Returns [`io::Error`] if client certificate/key is invalid or mismatched.
fn build_client_config(config: &TlsConfig) -> io::Result<ClientConfig> {
    let root_store = match &config.ca {
        Some(ca) => load_custom_roots(ca)?,
        None => load_default_roots()?,
    };

    let builder = if config.danger_skip_verify {
        ClientConfig::builder()
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(NoVerifier))
    } else {
        ClientConfig::builder().with_root_certificates(root_store)
    };

    match &config.client_auth {
        Some(auth) => {
            let certs = load_certs(&auth.cert)?;
            let key = load_private_key(&auth.key)?;
            builder
                .with_client_auth_cert(certs, key)
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))
        }
        None => Ok(builder.with_no_client_auth()),
    }
}

/// Certificate verifier that accepts any server certificate (DANGEROUS, testing only)
#[derive(Debug)]
struct NoVerifier;

impl rustls::client::danger::ServerCertVerifier for NoVerifier {
    fn verify_server_cert(
        &self,
        _end_entity: &rustls::pki_types::CertificateDer<'_>,
        _intermediates: &[rustls::pki_types::CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: rustls::pki_types::UnixTime,
    ) -> Result<rustls::client::danger::ServerCertVerified, rustls::Error> {
        Ok(rustls::client::danger::ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        _message: &[u8],
        _cert: &rustls::pki_types::CertificateDer<'_>,
        _dss: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        Ok(rustls::client::danger::HandshakeSignatureValid::assertion())
    }

    fn verify_tls13_signature(
        &self,
        _message: &[u8],
        _cert: &rustls::pki_types::CertificateDer<'_>,
        _dss: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        Ok(rustls::client::danger::HandshakeSignatureValid::assertion())
    }

    fn supported_verify_schemes(&self) -> Vec<rustls::SignatureScheme> {
        rustls::crypto::aws_lc_rs::default_provider()
            .signature_verification_algorithms
            .supported_schemes()
    }
}

/// Load default root certificate store based on feature flags
///
/// # Errors
///
/// With `tls-rustls-native-certs`, system cert loading failure may result in
/// an empty store (does not error). Without it, embedded webpki roots are used
/// and this function cannot fail.
fn load_default_roots() -> io::Result<RootCertStore> {
    let mut store = RootCertStore::empty();

    #[cfg(feature = "tls-rustls-native-certs")]
    {
        for cert in rustls_native_certs::load_native_certs().certs {
            let _ = store.add(cert);
        }
    }

    #[cfg(not(feature = "tls-rustls-native-certs"))]
    {
        store.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    }

    Ok(store)
}

/// Load custom CA certificate chain from a user-specified source
///
/// # Errors
///
/// Returns [`io::Error`] if PEM data reading or certificate parsing fails.
fn load_custom_roots(source: &Cert) -> io::Result<RootCertStore> {
    let pem_data = source.read()?;
    let mut store = RootCertStore::empty();

    for cert in rustls_pemfile::certs(&mut pem_data.as_slice()) {
        let cert = cert.map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
        store
            .add(cert)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
    }

    Ok(store)
}

/// Load client certificate chain from PEM source
///
/// # Errors
///
/// Returns [`io::Error`] if PEM data reading fails or certificate format is invalid.
fn load_certs(source: &Cert) -> io::Result<Vec<rustls::pki_types::CertificateDer<'static>>> {
    let pem_data = source.read()?;
    rustls_pemfile::certs(&mut pem_data.as_slice())
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))
}

/// Load private key from PEM source (tries PKCS8, RSA, then EC formats)
///
/// # Errors
///
/// Returns [`io::Error`] if PEM data reading fails or no valid private key is found.
fn load_private_key(source: &Cert) -> io::Result<rustls::pki_types::PrivateKeyDer<'static>> {
    let pem_data = source.read()?;
    rustls_pemfile::private_key(&mut pem_data.as_slice())?
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "no private key found in PEM"))
}
