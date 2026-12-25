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
//!
//! Records must reach TCP in the order they were encrypted, so a thread that
//! produced records acquires `tcp_write` before releasing `conn`.

use std::io::{self, Read, Write};
use std::net::{Shutdown, TcpStream, ToSocketAddrs};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use rustls::crypto::CryptoProvider;
use rustls::pki_types::ServerName;
use rustls::{ClientConfig, ClientConnection, RootCertStore};
use symqtt::transport::{Transport, WriteTimeout};

use super::{CertificateDer, TlsConfig};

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
    /// Create a builder for configuring and establishing a TLS connection
    pub fn builder<A: ToSocketAddrs>(addr: A, config: TlsConfig) -> TlsTransportBuilder<A> {
        TlsTransportBuilder {
            addr,
            config,
            nodelay: false,
            connect_timeout: None,
        }
    }

    /// Establish a TLS connection to `addr` using the given config
    ///
    /// Performs TCP connect, TLS handshake, then splits into independent
    /// read/write halves. After this call, read and write can proceed
    /// concurrently without blocking each other.
    ///
    /// Blocks until the OS-level TCP timeout and has no handshake timeout;
    /// use [`TlsTransport::builder`] to bound both.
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
        let mut conn = new_connection(config)?;
        conn.complete_io(&mut tcp)?;
        Self::split_conn(tcp, conn)
    }

    /// Split a handshaken connection into read/write halves
    ///
    /// # Errors
    ///
    /// Returns [`io::Error`] if the internal `try_clone` (fd duplication) fails.
    fn split_conn(tcp: TcpStream, conn: ClientConnection) -> io::Result<Self> {
        let conn = Arc::new(Mutex::new(conn));
        // Clone fd for write half; read half retains the original
        let tcp_write = Arc::new(Mutex::new(tcp.try_clone()?));

        Ok(Self {
            read: TlsReadHalf {
                tcp_read: tcp,
                conn: conn.clone(),
                tcp_write: tcp_write.clone(),
                buf: Vec::with_capacity(256),
                cipher: vec![0u8; 16384].into_boxed_slice(),
                cipher_start: 0,
                cipher_end: 0,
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

/// Builder for configuring a [`TlsTransport`] connection
pub struct TlsTransportBuilder<A> {
    addr: A,
    config: TlsConfig,
    nodelay: bool,
    connect_timeout: Option<Duration>,
}

impl<A: ToSocketAddrs> TlsTransportBuilder<A> {
    /// Set the connection timeout
    ///
    /// Bounds the TCP connect and each socket read/write during the TLS
    /// handshake. Without this, the TCP connect blocks until the OS-level
    /// timeout (typically 60-120s) and the handshake blocks indefinitely.
    pub fn connect_timeout(mut self, timeout: Duration) -> Self {
        self.connect_timeout = Some(timeout);
        self
    }

    /// Enable or disable `TCP_NODELAY` (Nagle's algorithm)
    ///
    /// When `true`, small packets are sent immediately without waiting to
    /// coalesce with subsequent writes. Recommended for MQTT to reduce latency.
    pub fn nodelay(mut self, nodelay: bool) -> Self {
        self.nodelay = nodelay;
        self
    }

    /// Establish the TCP connection and complete the TLS handshake
    ///
    /// Socket read/write timeouts are cleared after the handshake; write
    /// timeouts are then controlled through [`WriteTimeout`].
    ///
    /// # Errors
    ///
    /// Returns [`io::Error`] if DNS resolution fails.
    ///
    /// Returns [`io::Error`] if the TCP connect or the TLS handshake times out
    /// (`ErrorKind::TimedOut` or `ErrorKind::WouldBlock`, platform dependent).
    ///
    /// Returns [`io::Error`] if TLS handshake fails (certificate verification
    /// failure, protocol version mismatch, etc.).
    ///
    /// Returns [`io::Error`] if certificate or key data is invalid.
    pub fn connect(self) -> io::Result<TlsTransport> {
        let mut tcp = match self.connect_timeout {
            Some(timeout) => {
                // Iterate all resolved addresses, try each
                let mut last_err = None;
                let mut connected = None;
                for sock_addr in self.addr.to_socket_addrs()? {
                    match TcpStream::connect_timeout(&sock_addr, timeout) {
                        Ok(s) => {
                            connected = Some(s);
                            break;
                        }
                        Err(e) => last_err = Some(e),
                    }
                }
                connected.ok_or_else(|| {
                    last_err.unwrap_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "no addresses resolved"))
                })?
            }
            None => TcpStream::connect(self.addr)?,
        };
        tcp.set_nodelay(self.nodelay)?;

        let mut conn = new_connection(&self.config)?;
        tcp.set_read_timeout(self.connect_timeout)?;
        tcp.set_write_timeout(self.connect_timeout)?;
        conn.complete_io(&mut tcp)?;
        tcp.set_read_timeout(None)?;
        tcp.set_write_timeout(None)?;

        TlsTransport::split_conn(tcp, conn)
    }
}

/// Read half — owns a TCP read fd, shares TLS state and TCP write fd
pub struct TlsReadHalf {
    tcp_read: TcpStream,
    conn: TlsConn,
    tcp_write: TcpWriter,
    /// Buffered TLS control data pending flush (key update responses, alerts)
    buf: Vec<u8>,
    /// Ciphertext read from TCP, not yet fed to rustls
    cipher: Box<[u8]>,
    /// Unfed ciphertext is `cipher[cipher_start..cipher_end]`
    cipher_start: usize,
    cipher_end: usize,
}

/// Feed ciphertext into TLS engine until plaintext becomes readable, and
/// collect any outbound control records (key update responses, alerts) into `buf`
///
/// # Returns
///
/// Number of bytes of `data` consumed; the caller keeps the rest for the next call
///
/// # Errors
///
/// Returns [`io::Error`] if the TLS engine fails to process ciphertext
/// (e.g. decryption error, MAC verification failure).
fn feed_and_drain(conn: &mut ClientConnection, data: &[u8], buf: &mut Vec<u8>) -> io::Result<usize> {
    let mut remaining = data;
    while !remaining.is_empty() {
        let n = conn.read_tls(&mut remaining)?;
        if n == 0 {
            break;
        }
        let state = conn
            .process_new_packets()
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
        // rustls rejects more ciphertext once buffered plaintext exceeds its limit, so the caller drains it first
        if state.plaintext_bytes_to_read() > 0 {
            break;
        }
    }
    // Collect control records produced by the engine (e.g. key update response)
    if conn.wants_write() {
        buf.clear();
        while conn.wants_write() {
            conn.write_tls(buf)?;
        }
    }
    Ok(data.len() - remaining.len())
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

            // Read TCP only after the previous ciphertext is fully fed
            if self.cipher_start == self.cipher_end {
                // Release lock before blocking TCP read
                drop(conn);

                let n = self.tcp_read.read(&mut self.cipher)?;
                if n == 0 {
                    return Ok(0);
                }
                self.cipher_start = 0;
                self.cipher_end = n;

                conn = self.conn.lock().unwrap();
            }

            let fed = feed_and_drain(
                &mut conn,
                &self.cipher[self.cipher_start..self.cipher_end],
                &mut self.buf,
            )?;
            self.cipher_start += fed;
            let result = conn.reader().read(buf);
            if !self.buf.is_empty() {
                // Take tcp_write before releasing conn so control records keep their encryption order
                let mut w = self.tcp_write.lock().unwrap();
                drop(conn);
                w.write_all(&self.buf)?;
                self.buf.clear();
            }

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

        // Batch write ciphertext to TCP; take tcp_write before releasing conn to keep record order
        let mut w = self.tcp_write.lock().unwrap();
        drop(conn);
        w.write_all(&self.buf)?;
        self.buf.clear();
        Ok(n)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.buf.clear();

        let mut conn = self.conn.lock().unwrap();
        drain_tls(&mut conn, &mut self.buf)?;
        let mut w = self.tcp_write.lock().unwrap();
        drop(conn);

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

        let mut w = self.tcp_write.lock().unwrap();
        drop(conn);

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

/// Create a client connection for the SNI name in `config`, ready to handshake
///
/// # Errors
///
/// Returns [`io::Error`] if building the [`ClientConfig`] fails.
///
/// Returns [`io::Error`] if `config.server_name` is not a valid DNS name or IP address.
fn new_connection(config: &TlsConfig) -> io::Result<ClientConnection> {
    let tls_config = build_client_config(config)?;
    let server_name =
        ServerName::try_from(config.server_name.clone()).map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?;
    ClientConnection::new(Arc::new(tls_config), server_name).map_err(io::Error::other)
}

/// Build a rustls [`ClientConfig`] from user-provided [`TlsConfig`]
///
/// # Errors
///
/// Returns [`io::Error`] if a CA certificate is not a valid trust anchor.
///
/// Returns [`io::Error`] if client certificate/key is invalid or mismatched.
///
/// Returns [`io::Error`] if the crypto provider supports none of the default protocol versions.
fn build_client_config(config: &TlsConfig) -> io::Result<ClientConfig> {
    let root_store = match &config.ca {
        Some(ca) => load_custom_roots(ca)?,
        None => load_default_roots()?,
    };

    // Prefer a process-level provider installed by the application; fall back to aws-lc-rs
    let provider = CryptoProvider::get_default()
        .cloned()
        .unwrap_or_else(|| Arc::new(rustls::crypto::aws_lc_rs::default_provider()));
    let builder = ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?;
    let builder = if config.danger_skip_verify {
        builder
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(NoVerifier))
    } else {
        builder.with_root_certificates(root_store)
    };

    match &config.client_auth {
        Some(auth) => builder
            .with_client_auth_cert(auth.cert_chain.clone(), auth.key.clone_key())
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e)),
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

/// Build a root store from user-provided CA certificates
///
/// # Errors
///
/// Returns [`io::Error`] if a certificate cannot be parsed as a trust anchor.
fn load_custom_roots(ca: &[CertificateDer<'static>]) -> io::Result<RootCertStore> {
    let mut store = RootCertStore::empty();
    for cert in ca {
        store
            .add(cert.clone())
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
    }

    Ok(store)
}

#[cfg(test)]
mod tests {
    use std::net::TcpListener;
    use std::time::Instant;

    use super::*;

    fn tls_config() -> TlsConfig {
        TlsConfig {
            server_name: "localhost".to_string(),
            ca: None,
            client_auth: None,
            danger_skip_verify: false,
        }
    }

    #[test]
    fn test_builder_connect_errors() {
        // listen: true keeps a listener that never answers the ClientHello; false closes the port
        let cases: &[(&str, bool, &[io::ErrorKind])] = &[
            (
                "handshake timeout",
                true,
                &[io::ErrorKind::WouldBlock, io::ErrorKind::TimedOut],
            ),
            ("connection refused", false, &[io::ErrorKind::ConnectionRefused]),
        ];
        for &(name, listen, want) in cases {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let addr = listener.local_addr().unwrap();
            let _listener = listen.then_some(listener);

            let start = Instant::now();
            let err = match TlsTransport::builder(addr, tls_config())
                .connect_timeout(Duration::from_millis(200))
                .connect()
            {
                Ok(_) => panic!("{name}: connect succeeded"),
                Err(e) => e,
            };
            assert!(want.contains(&err.kind()), "{name}: kind={:?}, err={err}", err.kind());
            assert!(
                start.elapsed() < Duration::from_secs(1),
                "{name}: took {:?}",
                start.elapsed()
            );
        }
    }
}
