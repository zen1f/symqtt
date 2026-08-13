//! TCP transport implementation using `std::net::TcpStream`
//!
//! Splits a single TCP connection into independent read/write halves via
//! [`TcpStream::try_clone`], enabling concurrent reads and writes from
//! separate threads without locking the entire stream.

use std::io;
use std::net::{Shutdown, TcpStream, ToSocketAddrs};
use std::time::Duration;

use symqtt::transport::{Transport, WriteTimeout};

/// TCP transport that owns a pre-split connection
///
/// Created via [`TcpTransport::builder`]. The internal `try_clone`
/// happens at construction time so that [`Transport::split`] is infallible.
pub struct TcpTransport {
    read: TcpStream,
    write: TcpStream,
}

impl TcpTransport {
    /// Create a builder for configuring and establishing a TCP connection
    pub fn builder(addr: impl ToSocketAddrs) -> TcpTransportBuilder<impl ToSocketAddrs> {
        TcpTransportBuilder {
            addr,
            nodelay: false,
            read_timeout: None,
            connect_timeout: None,
        }
    }
}

impl Transport for TcpTransport {
    type Read = TcpStream;
    type Write = TcpWriter;

    fn split(self) -> (TcpStream, TcpWriter) {
        let writer = TcpWriter {
            inner: self.write,
            write_timeout: None,
        };
        (self.read, writer)
    }
}

/// Builder for configuring a [`TcpTransport`] connection
pub struct TcpTransportBuilder<A> {
    addr: A,
    nodelay: bool,
    read_timeout: Option<Duration>,
    connect_timeout: Option<Duration>,
}

impl<A: ToSocketAddrs> TcpTransportBuilder<A> {
    /// Set the TCP connection timeout
    ///
    /// When set, the connection attempt will fail with a timeout error if the
    /// handshake does not complete within the given duration. Without this,
    /// the connection blocks until the OS-level timeout (typically 60-120s).
    pub fn connect_timeout(mut self, timeout: Duration) -> Self {
        self.connect_timeout = Some(timeout);
        self
    }

    /// Set the read timeout applied after connection
    ///
    /// `None` means reads will block indefinitely (the default).
    pub fn read_timeout(mut self, timeout: Duration) -> Self {
        self.read_timeout = Some(timeout);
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

    /// Establish the TCP connection with the configured options
    ///
    /// # Errors
    ///
    /// Returns [`io::Error`] if DNS resolution fails.
    ///
    /// Returns [`io::Error`] if the connection times out or TCP handshake fails.
    ///
    /// Returns [`io::Error`] if the internal `try_clone` (fd duplication) fails.
    pub fn connect(self) -> io::Result<TcpTransport> {
        let stream = if let Some(timeout) = self.connect_timeout {
            // With timeout: iterate all resolved addresses, try each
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
        } else {
            TcpStream::connect(self.addr)?
        };

        stream.set_nodelay(self.nodelay)?;
        if let Some(timeout) = self.read_timeout {
            stream.set_read_timeout(Some(timeout))?;
        }

        // Clone fd to split into independent read/write halves
        let write = stream.try_clone()?;
        Ok(TcpTransport { read: stream, write })
    }
}

/// Write half of a TCP connection
///
/// Newtype over [`TcpStream`] to satisfy the orphan rule when implementing
/// [`WriteTimeout`] (defined in the `symqtt` crate) for a std type.
pub struct TcpWriter {
    inner: TcpStream,
    write_timeout: Option<Duration>,
}

impl io::Write for TcpWriter {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.inner.write(buf)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.inner.flush()
    }
}

impl WriteTimeout for TcpWriter {
    fn set_write_timeout(&self, timeout: Option<Duration>) -> io::Result<()> {
        // Skip syscall if timeout unchanged
        if timeout == self.write_timeout {
            return Ok(());
        }
        self.inner.set_write_timeout(timeout)
    }

    fn shutdown(&self) -> io::Result<()> {
        self.inner.shutdown(Shutdown::Both)
    }
}
