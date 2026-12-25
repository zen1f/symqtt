//! Test infrastructure for v5 Client integration tests.

use std::io::{self, Read, Write};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::BytesMut;
use symqtt::transport::{Transport, WriteTimeout};
use symqtt::v5::{self, ConnectOptions, InboundHandler};
use symqtt_codec::v5 as codec;

pub type SharedBuf = Arc<Mutex<Vec<u8>>>;

pub struct MockReader {
    pub data: Vec<u8>,
    pub pos: usize,
    pub block_on_empty: bool,
    pub shutdown_rx: Option<std::sync::mpsc::Receiver<()>>,
    /// If set, the reader will pause after delivering `pause_after` bytes,
    /// waiting briefly before delivering the rest.
    pub pause_after: Option<usize>,
    pub paused: bool,
    /// If set, `read()` returns this error once `data` is exhausted
    pub fail_with: Option<io::ErrorKind>,
}

impl MockReader {
    pub fn new(data: Vec<u8>) -> Self {
        Self {
            data,
            pos: 0,
            block_on_empty: false,
            shutdown_rx: None,
            pause_after: None,
            paused: false,
            fail_with: None,
        }
    }
}

impl Read for MockReader {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        // If we have a pause point and haven't paused yet, limit read to that point
        if let Some(pause_at) = self.pause_after {
            if !self.paused && self.pos >= pause_at {
                self.paused = true;
                // Give the caller time to set up tracking
                std::thread::sleep(Duration::from_millis(50));
            }
        }

        if self.pos >= self.data.len() {
            if let Some(kind) = self.fail_with {
                return Err(io::Error::new(kind, "mock read failure"));
            }
            if self.block_on_empty {
                if let Some(ref rx) = self.shutdown_rx {
                    let _ = rx.recv();
                } else {
                    std::thread::sleep(Duration::from_secs(30));
                }
                return Ok(0);
            }
            return Ok(0);
        }

        let mut limit = self.data.len();
        if let Some(pause_at) = self.pause_after {
            if !self.paused && self.pos < pause_at {
                limit = pause_at;
            }
        }

        let remaining = &self.data[self.pos..limit.min(self.data.len())];
        let n = remaining.len().min(buf.len());
        buf[..n].copy_from_slice(&remaining[..n]);
        self.pos += n;
        Ok(n)
    }
}

pub struct MockWriter {
    pub capture: SharedBuf,
    pub shutdown_tx: Option<std::sync::mpsc::Sender<()>>,
}

impl MockWriter {
    pub fn new(capture: SharedBuf) -> Self {
        Self {
            capture,
            shutdown_tx: None,
        }
    }
}

impl Write for MockWriter {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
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
        if let Some(ref tx) = self.shutdown_tx {
            let _ = tx.send(());
        }
        Ok(())
    }
}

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

#[derive(Clone)]
pub struct MockHandler {
    pub publishes: Arc<Mutex<Vec<codec::Publish>>>,
    pub disconnects: Arc<Mutex<Vec<String>>>,
    pub server_disconnects: Arc<Mutex<Vec<codec::Disconnect>>>,
}

impl MockHandler {
    pub fn new() -> Self {
        Self {
            publishes: Arc::new(Mutex::new(Vec::new())),
            disconnects: Arc::new(Mutex::new(Vec::new())),
            server_disconnects: Arc::new(Mutex::new(Vec::new())),
        }
    }
}

impl InboundHandler for MockHandler {
    fn on_publish(&self, msg: &codec::Publish) {
        self.publishes.lock().unwrap().push(msg.clone());
    }

    fn on_disconnect(&self, reason: &v5::Error) {
        self.disconnects.lock().unwrap().push(reason.to_string());
    }

    fn on_server_disconnect(&self, disconnect: &codec::Disconnect) {
        self.server_disconnects.lock().unwrap().push(disconnect.clone());
    }
}

pub fn encode_packet(pkt: &codec::Packet) -> Vec<u8> {
    let mut buf = BytesMut::with_capacity(256);
    pkt.encode(&mut buf).expect("encode failed");
    buf.to_vec()
}

pub fn decode_all_packets(raw: &[u8]) -> Vec<codec::Packet> {
    let mut buf = BytesMut::from(raw);
    let mut packets = Vec::new();
    loop {
        match codec::Packet::decode(&mut buf) {
            Ok(Some(pkt)) => packets.push(pkt),
            Ok(None) => break,
            Err(e) => panic!("failed to decode: {e}"),
        }
    }
    packets
}

pub fn mock_transport(broker_data: Vec<u8>) -> (MockTransport, SharedBuf) {
    mock_transport_with_pause(broker_data, None)
}

pub fn mock_transport_with_pause(broker_data: Vec<u8>, pause_after: Option<usize>) -> (MockTransport, SharedBuf) {
    let capture: SharedBuf = Arc::new(Mutex::new(Vec::new()));
    let (shutdown_tx, shutdown_rx) = std::sync::mpsc::channel();

    let reader = MockReader {
        data: broker_data,
        pos: 0,
        block_on_empty: true,
        shutdown_rx: Some(shutdown_rx),
        pause_after,
        paused: false,
        fail_with: None,
    };
    let writer = MockWriter {
        capture: capture.clone(),
        shutdown_tx: Some(shutdown_tx),
    };

    (MockTransport { reader, writer }, capture)
}

pub fn mock_transport_eof(broker_data: Vec<u8>) -> (MockTransport, SharedBuf) {
    let capture: SharedBuf = Arc::new(Mutex::new(Vec::new()));
    let reader = MockReader::new(broker_data);
    let writer = MockWriter::new(capture.clone());
    (MockTransport { reader, writer }, capture)
}

pub fn test_connect_opts() -> ConnectOptions {
    ConnectOptions {
        client_id: "test-v5".to_string(),
        clean_start: true,
        keep_alive: Duration::from_secs(0),
        connect_timeout: Some(Duration::from_secs(1)),
        ..Default::default()
    }
}

pub fn connack_success() -> Vec<u8> {
    encode_packet(&codec::Packet::ConnAck(codec::ConnAck {
        session_present: false,
        reason_code: codec::ReasonCode::Success,
        properties: codec::ConnAckProperties::default(),
    }))
}

pub fn connack_with_props(props: codec::ConnAckProperties) -> Vec<u8> {
    encode_packet(&codec::Packet::ConnAck(codec::ConnAck {
        session_present: false,
        reason_code: codec::ReasonCode::Success,
        properties: props,
    }))
}

pub fn connack_session_present() -> Vec<u8> {
    encode_packet(&codec::Packet::ConnAck(codec::ConnAck {
        session_present: true,
        reason_code: codec::ReasonCode::Success,
        properties: codec::ConnAckProperties::default(),
    }))
}
