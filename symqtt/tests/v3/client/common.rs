//! Test infrastructure for v3 Client integration tests.
//!
//! Provides MockTransport (paired in-memory channels), MockHandler (records
//! callbacks), and encoding/decoding helpers.

use std::io::{self, Read, Write};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::BytesMut;
use symqtt::transport::{Transport, WriteTimeout};
use symqtt::v3::{self, ConnectOptions, InboundHandler};
use symqtt_codec::v3 as codec;

/// Thread-safe byte buffer for capturing written data.
pub type SharedBuf = Arc<Mutex<Vec<u8>>>;

/// Configurable read half: feeds pre-set bytes, optionally delays, then returns
/// EOF or blocks indefinitely.
pub struct MockReader {
    /// Data fed to the client's read thread, consumed sequentially.
    pub data: Vec<u8>,
    /// Current read position in `data`.
    pub pos: usize,
    /// If set, `read()` sleeps this long BEFORE returning data (first call only).
    pub initial_delay: Option<Duration>,
    /// If true, blocks forever after data is exhausted (instead of returning EOF).
    pub block_on_empty: bool,
    /// Used to signal the blocked reader to unblock (e.g. when writer is shut down).
    pub shutdown_rx: Option<std::sync::mpsc::Receiver<()>>,
    /// If set, `read()` returns this error once `data` is exhausted.
    pub fail_with: Option<io::ErrorKind>,
}

impl MockReader {
    pub fn new(data: Vec<u8>) -> Self {
        Self {
            data,
            pos: 0,
            initial_delay: None,
            block_on_empty: false,
            shutdown_rx: None,
            fail_with: None,
        }
    }

    /// Create a reader that delays `dur` before returning ANY data (simulates slow broker).
    pub fn with_delay(data: Vec<u8>, dur: Duration) -> Self {
        Self {
            data,
            pos: 0,
            initial_delay: Some(dur),
            block_on_empty: false,
            shutdown_rx: None,
            fail_with: None,
        }
    }
}

impl Read for MockReader {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        // One-time initial delay (for timeout testing)
        if let Some(delay) = self.initial_delay.take() {
            std::thread::sleep(delay);
        }

        if self.pos >= self.data.len() {
            if let Some(kind) = self.fail_with {
                return Err(io::Error::new(kind, "mock read failure"));
            }
            if self.block_on_empty {
                // Block until shutdown signal arrives
                if let Some(ref rx) = self.shutdown_rx {
                    let _ = rx.recv();
                } else {
                    // Fallback: sleep a long time (test timeout will catch)
                    std::thread::sleep(Duration::from_secs(30));
                }
                return Ok(0);
            }
            return Ok(0); // EOF
        }

        let remaining = &self.data[self.pos..];
        let n = remaining.len().min(buf.len());
        buf[..n].copy_from_slice(&remaining[..n]);
        self.pos += n;
        Ok(n)
    }
}

/// Captures all writes; can inject IO errors after N writes.
pub struct MockWriter {
    pub capture: SharedBuf,
    /// Number of `write`/`write_all` calls made so far.
    pub write_count: usize,
    /// If set, return an IO error once write_count exceeds this value.
    pub error_after: Option<usize>,
    /// Shutdown signal sender — dropping it or sending unblocks the paired MockReader.
    pub shutdown_tx: Option<std::sync::mpsc::Sender<()>>,
}

impl MockWriter {
    pub fn new(capture: SharedBuf) -> Self {
        Self {
            capture,
            write_count: 0,
            error_after: None,
            shutdown_tx: None,
        }
    }
}

impl Write for MockWriter {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.write_count += 1;
        if let Some(limit) = self.error_after {
            if self.write_count > limit {
                return Err(io::Error::new(io::ErrorKind::BrokenPipe, "mock write error"));
            }
        }
        self.capture.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl WriteTimeout for MockWriter {
    fn set_write_timeout(&self, _timeout: Option<Duration>) -> io::Result<()> {
        Ok(())
    }

    fn shutdown(&self) -> io::Result<()> {
        // Signal the paired reader to unblock
        if let Some(ref tx) = self.shutdown_tx {
            let _ = tx.send(());
        }
        Ok(())
    }
}

/// A test transport assembled from MockReader + MockWriter.
pub struct MockTransport {
    pub reader: MockReader,
    pub writer: MockWriter,
}

impl Transport for MockTransport {
    type Read = MockReader;
    type Write = MockWriter;

    fn split(self) -> (MockReader, MockWriter) {
        (self.reader, self.writer)
    }
}

/// Records all handler callbacks for test assertions.
#[derive(Clone)]
pub struct MockHandler {
    pub publishes: Arc<Mutex<Vec<codec::Publish>>>,
    pub disconnects: Arc<Mutex<Vec<String>>>,
}

impl MockHandler {
    pub fn new() -> Self {
        Self {
            publishes: Arc::new(Mutex::new(Vec::new())),
            disconnects: Arc::new(Mutex::new(Vec::new())),
        }
    }
}

impl InboundHandler for MockHandler {
    fn on_publish(&self, msg: &codec::Publish) {
        self.publishes.lock().unwrap().push(msg.clone());
    }

    fn on_disconnect(&self, reason: &v3::Error) {
        self.disconnects.lock().unwrap().push(reason.to_string());
    }
}

/// Encode a packet to wire bytes (for feeding to MockReader).
pub fn encode_packet(pkt: &codec::Packet) -> Vec<u8> {
    let mut buf = BytesMut::with_capacity(256);
    pkt.encode(&mut buf).expect("encode failed");
    buf.to_vec()
}

/// Decode all complete packets from raw bytes (for asserting what the client sent).
pub fn decode_all_packets(raw: &[u8]) -> Vec<codec::Packet> {
    let mut buf = BytesMut::from(raw);
    let mut packets = Vec::new();
    loop {
        match codec::Packet::decode(&mut buf) {
            Ok(Some(pkt)) => packets.push(pkt),
            Ok(None) => break,
            Err(e) => panic!("failed to decode captured packet: {e}"),
        }
    }
    packets
}

/// Build a MockTransport where the reader feeds `broker_data` then blocks until
/// shutdown. Returns (transport, write_capture) so tests can inspect what the
/// client sent.
pub fn mock_transport(broker_data: Vec<u8>) -> (MockTransport, SharedBuf) {
    let capture: SharedBuf = Arc::new(Mutex::new(Vec::new()));
    let (shutdown_tx, shutdown_rx) = std::sync::mpsc::channel();

    let reader = MockReader {
        data: broker_data,
        pos: 0,
        initial_delay: None,
        block_on_empty: true,
        shutdown_rx: Some(shutdown_rx),
        fail_with: None,
    };
    let writer = MockWriter {
        capture: capture.clone(),
        write_count: 0,
        error_after: None,
        shutdown_tx: Some(shutdown_tx),
    };

    (MockTransport { reader, writer }, capture)
}

/// Build a MockTransport where the reader feeds data then returns EOF immediately
/// (no blocking). Used for tests that want the read thread to terminate naturally.
pub fn mock_transport_eof(broker_data: Vec<u8>) -> (MockTransport, SharedBuf) {
    let capture: SharedBuf = Arc::new(Mutex::new(Vec::new()));

    let reader = MockReader::new(broker_data);
    let writer = MockWriter {
        capture: capture.clone(),
        write_count: 0,
        error_after: None,
        shutdown_tx: None,
    };

    (MockTransport { reader, writer }, capture)
}

/// Create minimal ConnectOptions for testing with keepalive disabled.
pub fn test_connect_opts() -> ConnectOptions {
    ConnectOptions {
        client_id: "test-client".to_string(),
        clean_session: true,
        keep_alive: Duration::from_secs(0),
        will: None,
        username: None,
        password: None,
        connect_timeout: Some(Duration::from_secs(1)),
        ping_timeout: None,
    }
}

/// CONNACK(Accepted, session_present=false) encoded bytes.
pub fn connack_accepted() -> Vec<u8> {
    encode_packet(&codec::Packet::ConnAck(codec::ConnAck {
        session_present: false,
        return_code: codec::ConnectReturnCode::Accepted,
    }))
}

/// CONNACK(Accepted, session_present=true) encoded bytes.
pub fn connack_session_present() -> Vec<u8> {
    encode_packet(&codec::Packet::ConnAck(codec::ConnAck {
        session_present: true,
        return_code: codec::ConnectReturnCode::Accepted,
    }))
}
