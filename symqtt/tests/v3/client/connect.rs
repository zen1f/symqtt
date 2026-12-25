use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use symqtt::v3::{Client, Session};
use symqtt_codec::v3 as codec;

use super::common::{
    MockHandler, MockReader, MockTransport, MockWriter, SharedBuf, connack_accepted, connack_session_present,
    decode_all_packets, encode_packet, mock_transport, mock_transport_eof, test_connect_opts,
};

#[test]
fn connect_succeeds_when_broker_accepts() {
    let (transport, _capture) = mock_transport(connack_accepted());
    let handler = MockHandler::new();
    let session = Session::new();

    let client = Client::connect(test_connect_opts(), handler, session, transport).unwrap();
    assert!(client.is_connected());
    client.disconnect(Some(Duration::from_secs(1)));
}

#[test]
fn connect_fails_with_refused_error_on_bad_credentials() {
    let connack = encode_packet(&codec::Packet::ConnAck(codec::ConnAck {
        session_present: false,
        return_code: codec::ConnectReturnCode::BadCredentials,
    }));
    let (transport, _capture) = mock_transport_eof(connack);
    let handler = MockHandler::new();
    let session = Session::new();

    let result = Client::connect(test_connect_opts(), handler, session, transport);
    match result {
        Err(symqtt::v3::Error::ConnectRefused(codec::ConnectReturnCode::BadCredentials)) => {}
        Err(e) => panic!("expected ConnectRefused(BadCredentials), got: {e:?}"),
        Ok(_) => panic!("expected ConnectRefused(BadCredentials), got: Ok"),
    }
}

#[test]
fn connect_fails_with_timeout_when_no_connack_received() {
    let connack = connack_accepted();
    let reader = MockReader::with_delay(connack, Duration::from_millis(200));
    let capture: SharedBuf = Arc::new(Mutex::new(Vec::new()));
    let writer = MockWriter::new(capture.clone());
    let transport = MockTransport { reader, writer };

    let mut opts = test_connect_opts();
    opts.connect_timeout = Some(Duration::from_millis(50));

    let handler = MockHandler::new();
    let session = Session::new();

    let result = Client::connect(opts, handler, session, transport);
    match result {
        Err(symqtt::v3::Error::Timeout) => {}
        Err(e) => panic!("expected Timeout, got: {e:?}"),
        Ok(_) => panic!("expected Timeout, got: Ok"),
    }
}

#[test]
fn connect_retransmits_inflight_when_session_present() {
    let session = Session::new();
    let pkid = session.alloc_pkid().unwrap();
    let publish = codec::Publish {
        dup: false,
        qos: symqtt_codec::QoS::AtLeastOnce,
        retain: false,
        topic: "a/b".to_string(),
        pkid: Some(pkid),
        payload: Bytes::from("hello"),
    };
    let _rx = session.track_publish(pkid, publish.clone());

    let (transport, capture) = mock_transport(connack_session_present());
    let handler = MockHandler::new();

    let client = Client::connect(test_connect_opts(), handler, session, transport).unwrap();
    assert!(client.is_connected());

    // Give read/write threads a moment to finish retransmission
    std::thread::sleep(Duration::from_millis(50));
    client.disconnect(Some(Duration::from_secs(1)));

    let packets = decode_all_packets(&capture.lock().unwrap());
    let retransmitted = packets.iter().find(|p| matches!(p, codec::Packet::Publish(_)));
    match retransmitted {
        Some(codec::Packet::Publish(p)) => {
            assert!(p.dup, "retransmitted publish must have DUP=1");
            assert_eq!(p.pkid, Some(pkid));
            assert_eq!(p.topic, "a/b");
        }
        _ => panic!("expected a retransmitted PUBLISH in captured packets: {packets:?}"),
    }
}

#[test]
fn connect_clears_session_when_clean_session_indicated() {
    let session = Session::new();
    let pkid = session.alloc_pkid().unwrap();
    let publish = codec::Publish {
        dup: false,
        qos: symqtt_codec::QoS::AtLeastOnce,
        retain: false,
        topic: "a/b".to_string(),
        pkid: Some(pkid),
        payload: Bytes::from("hello"),
    };
    let _rx = session.track_publish(pkid, publish);

    let connack = encode_packet(&codec::Packet::ConnAck(codec::ConnAck {
        session_present: false,
        return_code: codec::ConnectReturnCode::Accepted,
    }));
    let (transport, capture) = mock_transport(connack);
    let handler = MockHandler::new();

    let client = Client::connect(test_connect_opts(), handler, session.clone(), transport).unwrap();
    std::thread::sleep(Duration::from_millis(50));
    client.disconnect(Some(Duration::from_secs(1)));

    let packets = decode_all_packets(&capture.lock().unwrap());
    let has_publish = packets.iter().any(|p| matches!(p, codec::Packet::Publish(_)));
    assert!(
        !has_publish,
        "no PUBLISH should be retransmitted when session_present=false: {packets:?}"
    );

    let new_pkid = session.alloc_pkid().unwrap();
    assert_eq!(new_pkid, 1, "session should be cleared, first alloc should be pkid=1");
}

#[test]
fn connect_returns_io_error_when_read_fails_before_connack() {
    let mut reader = MockReader::new(Vec::new());
    reader.fail_with = Some(std::io::ErrorKind::ConnectionReset);
    let writer = MockWriter::new(Arc::new(Mutex::new(Vec::new())));
    let transport = MockTransport { reader, writer };

    let start = std::time::Instant::now();
    let result = Client::connect(test_connect_opts(), MockHandler::new(), Session::new(), transport);
    match result {
        Err(symqtt::v3::Error::Io(e)) => assert_eq!(e.kind(), std::io::ErrorKind::ConnectionReset),
        Err(e) => panic!("expected Io(ConnectionReset), got: {e:?}"),
        Ok(_) => panic!("expected Io(ConnectionReset), got: Ok"),
    }
    assert!(
        start.elapsed() < Duration::from_millis(500),
        "took {:?}",
        start.elapsed()
    );
}

#[test]
fn connect_returns_disconnected_when_eof_before_connack() {
    let (transport, _capture) = mock_transport_eof(Vec::new());

    let start = std::time::Instant::now();
    let result = Client::connect(test_connect_opts(), MockHandler::new(), Session::new(), transport);
    match result {
        Err(symqtt::v3::Error::Disconnected) => {}
        Err(e) => panic!("expected Disconnected, got: {e:?}"),
        Ok(_) => panic!("expected Disconnected, got: Ok"),
    }
    assert!(
        start.elapsed() < Duration::from_millis(500),
        "took {:?}",
        start.elapsed()
    );
}
