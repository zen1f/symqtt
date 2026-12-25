use std::time::Duration;

use bytes::Bytes;
use symqtt::v5::{Client, ConnectOptions, Session};
use symqtt_codec::v5::{self as codec, ReasonCode};

use super::common::*;

#[test]
fn connect_success() {
    let broker_data = connack_success();
    let (transport, _capture) = mock_transport(broker_data);
    let handler = MockHandler::new();
    let session = Session::new();
    let opts = test_connect_opts();

    let client = Client::connect(opts, handler, session, transport).unwrap();
    assert!(client.is_connected());
    client.disconnect(ReasonCode::Success, Some(Duration::from_secs(1)));
}

#[test]
fn connect_refused() {
    let connack = encode_packet(&codec::Packet::ConnAck(codec::ConnAck {
        session_present: false,
        reason_code: ReasonCode::NotAuthorized,
        properties: codec::ConnAckProperties {
            reason_string: Some("bad credentials".to_string()),
            ..Default::default()
        },
    }));
    let (transport, _capture) = mock_transport_eof(connack);
    let handler = MockHandler::new();
    let session = Session::new();
    let opts = test_connect_opts();

    let result = Client::connect(opts, handler, session, transport);
    assert!(result.is_err());
    let err = result.unwrap_err();
    assert!(err.to_string().contains("NotAuthorized"));
}

#[test]
fn server_keep_alive_override() {
    let broker_data = connack_with_props(codec::ConnAckProperties {
        server_keep_alive: Some(15),
        ..Default::default()
    });
    let (transport, _capture) = mock_transport(broker_data);
    let handler = MockHandler::new();
    let session = Session::new();
    let opts = ConnectOptions {
        client_id: "test".to_string(),
        keep_alive: Duration::from_secs(60),
        connect_timeout: Some(Duration::from_secs(1)),
        ..Default::default()
    };

    let client = Client::connect(opts, handler, session, transport).unwrap();
    let props = client.server_properties();
    assert_eq!(props.server_keep_alive, Some(15));
    client.disconnect(ReasonCode::Success, Some(Duration::from_secs(1)));
}

#[test]
fn receive_maximum_negotiation() {
    let broker_data = connack_with_props(codec::ConnAckProperties {
        receive_maximum: Some(3),
        ..Default::default()
    });
    let (transport, _capture) = mock_transport(broker_data);
    let handler = MockHandler::new();
    let session = Session::new();
    let opts = test_connect_opts();

    let client = Client::connect(opts, handler, session, transport).unwrap();
    let props = client.server_properties();
    assert_eq!(props.receive_maximum, 3);
    client.disconnect(ReasonCode::Success, Some(Duration::from_secs(1)));
}

#[test]
fn drop_sends_disconnect_packet_to_broker() {
    let broker_data = connack_success();
    let (transport, capture) = mock_transport(broker_data);
    let handler = MockHandler::new();
    let session = Session::new();
    let opts = test_connect_opts();

    let client = Client::connect(opts, handler.clone(), session, transport).unwrap();
    drop(client);

    assert!(
        handler.disconnects.lock().unwrap().is_empty(),
        "Drop must not call on_disconnect"
    );
    let packets = decode_all_packets(&capture.lock().unwrap());
    let last = packets.last();
    assert!(
        matches!(last, Some(codec::Packet::Disconnect(_))),
        "last packet should be DISCONNECT: {packets:?}"
    );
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
        properties: codec::PublishProperties::default(),
        payload: Bytes::from("hello"),
    };
    let _rx = session.track_publish(pkid, publish);

    let (transport, capture) = mock_transport(connack_session_present());
    let handler = MockHandler::new();

    let client = Client::connect(test_connect_opts(), handler, session, transport).unwrap();
    assert!(client.is_connected());

    std::thread::sleep(Duration::from_millis(50));
    client.disconnect(ReasonCode::Success, Some(Duration::from_secs(1)));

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
fn connect_returns_io_error_when_read_fails_before_connack() {
    let mut reader = MockReader::new(Vec::new());
    reader.fail_with = Some(std::io::ErrorKind::ConnectionReset);
    let writer = MockWriter::new(std::sync::Arc::new(std::sync::Mutex::new(Vec::new())));
    let transport = MockTransport { reader, writer };

    let start = std::time::Instant::now();
    let result = Client::connect(test_connect_opts(), MockHandler::new(), Session::new(), transport);
    match result {
        Err(symqtt::v5::Error::Io(e)) => assert_eq!(e.kind(), std::io::ErrorKind::ConnectionReset),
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
        Err(symqtt::v5::Error::Disconnected) => {}
        Err(e) => panic!("expected Disconnected, got: {e:?}"),
        Ok(_) => panic!("expected Disconnected, got: Ok"),
    }
    assert!(
        start.elapsed() < Duration::from_millis(500),
        "took {:?}",
        start.elapsed()
    );
}

#[test]
fn read_error_reports_io_to_on_disconnect() {
    let connack = connack_success();
    // Pause after CONNACK so the read error lands after the handshake marks the connection alive
    let mut reader = MockReader::new(connack.clone());
    reader.pause_after = Some(connack.len());
    reader.fail_with = Some(std::io::ErrorKind::ConnectionReset);
    let writer = MockWriter::new(std::sync::Arc::new(std::sync::Mutex::new(Vec::new())));
    let transport = MockTransport { reader, writer };
    let handler = MockHandler::new();

    let client = Client::connect(test_connect_opts(), handler.clone(), Session::new(), transport).unwrap();
    std::thread::sleep(Duration::from_millis(200));

    assert!(!client.is_connected());
    let discs = handler.disconnects.lock().unwrap();
    assert_eq!(discs.len(), 1, "on_disconnect calls: {discs:?}");
    assert!(
        discs[0].starts_with("transport I/O"),
        "on_disconnect reason: {}",
        discs[0]
    );
}
