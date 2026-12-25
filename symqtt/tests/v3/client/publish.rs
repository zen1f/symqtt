use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use symqtt::v3::{Client, PublishMessage, QoS, Session};
use symqtt_codec::v3 as codec;

use super::common::{
    MockHandler, MockReader, MockTransport, MockWriter, SharedBuf, connack_accepted, decode_all_packets,
    mock_transport, test_connect_opts,
};

#[test]
fn publish_qos0_sends_packet_and_returns_no_token() {
    let (transport, capture) = mock_transport(connack_accepted());
    let handler = MockHandler::new();
    let session = Session::new();

    let client = Client::connect(test_connect_opts(), handler, session, transport).unwrap();

    let msg = PublishMessage::new("test/topic", Bytes::from("payload")).qos(QoS::AtMostOnce);
    let token = client.publish(&msg).unwrap();
    assert!(token.is_none(), "QoS 0 should return None");

    client.disconnect(Some(Duration::from_secs(1)));

    let packets = decode_all_packets(&capture.lock().unwrap());
    let publish = packets.iter().find(|p| matches!(p, codec::Packet::Publish(_)));
    match publish {
        Some(codec::Packet::Publish(p)) => {
            assert_eq!(p.qos, symqtt_codec::QoS::AtMostOnce);
            assert_eq!(p.topic, "test/topic");
            assert_eq!(p.payload, Bytes::from("payload"));
            assert_eq!(p.pkid, None);
        }
        _ => panic!("expected PUBLISH in captured packets"),
    }
}

#[test]
fn publish_qos1_allocates_pkid_and_returns_pending_token() {
    let (transport, capture) = mock_transport(connack_accepted());
    let handler = MockHandler::new();
    let session = Session::new();

    let client = Client::connect(test_connect_opts(), handler, session, transport).unwrap();

    let msg = PublishMessage::new("t", Bytes::from("d")).qos(QoS::AtLeastOnce);
    let token = client.publish(&msg).unwrap();
    assert!(token.is_some(), "QoS 1 should return Some(token)");

    let t = token.unwrap();
    assert!(t.try_recv().is_none(), "token should be pending");

    client.disconnect(Some(Duration::from_secs(1)));

    let packets = decode_all_packets(&capture.lock().unwrap());
    let publish = packets.iter().find(|p| matches!(p, codec::Packet::Publish(_)));
    match publish {
        Some(codec::Packet::Publish(p)) => {
            assert_eq!(p.qos, symqtt_codec::QoS::AtLeastOnce);
            assert!(p.pkid.is_some());
        }
        _ => panic!("expected PUBLISH in captured packets"),
    }
}

#[test]
fn publish_qos2_allocates_pkid_and_returns_pending_token() {
    let (transport, capture) = mock_transport(connack_accepted());
    let handler = MockHandler::new();
    let session = Session::new();

    let client = Client::connect(test_connect_opts(), handler, session, transport).unwrap();

    let msg = PublishMessage::new("t", Bytes::from("d")).qos(QoS::ExactlyOnce);
    let token = client.publish(&msg).unwrap();
    assert!(token.is_some(), "QoS 2 should return Some(token)");

    client.disconnect(Some(Duration::from_secs(1)));

    let packets = decode_all_packets(&capture.lock().unwrap());
    let publish = packets.iter().find(|p| matches!(p, codec::Packet::Publish(_)));
    match publish {
        Some(codec::Packet::Publish(p)) => {
            assert_eq!(p.qos, symqtt_codec::QoS::ExactlyOnce);
            assert!(p.pkid.is_some());
        }
        _ => panic!("expected PUBLISH in captured packets"),
    }
}

#[test]
fn publish_returns_window_full_when_all_ids_occupied() {
    let session = Session::with_max_inflight(2);
    let (transport, _capture) = mock_transport(connack_accepted());
    let handler = MockHandler::new();

    let client = Client::connect(test_connect_opts(), handler, session, transport).unwrap();

    let msg = PublishMessage::new("t", Bytes::from("d")).qos(QoS::AtLeastOnce);
    client.publish(&msg).unwrap();
    client.publish(&msg).unwrap();

    let result = client.publish(&msg);
    match result {
        Err(symqtt::v3::Error::WindowFull) => {}
        Err(e) => panic!("expected WindowFull, got: {e:?}"),
        Ok(_) => panic!("expected WindowFull, got: Ok"),
    }

    client.disconnect(Some(Duration::from_secs(1)));
}

#[test]
fn publish_on_closed_connection_returns_disconnected() {
    let (transport, _capture) = mock_transport(connack_accepted());
    let handler = MockHandler::new();
    let session = Session::new();

    let client = Client::connect(test_connect_opts(), handler, session, transport).unwrap();
    client.disconnect(Some(Duration::from_secs(1)));

    let msg = PublishMessage::new("t", Bytes::from("d")).qos(QoS::AtLeastOnce);
    let result = client.publish(&msg);
    match result {
        Err(symqtt::v3::Error::Disconnected) => {}
        Err(e) => panic!("expected Disconnected, got: {e:?}"),
        Ok(_) => panic!("expected Disconnected, got: Ok"),
    }
}

#[test]
fn publish_releases_pkid_on_write_failure() {
    let session = Session::with_max_inflight(2);
    let connack_data = connack_accepted();
    let (shutdown_tx, shutdown_rx) = std::sync::mpsc::channel();
    let capture: SharedBuf = Arc::new(Mutex::new(Vec::new()));

    let reader = MockReader {
        data: connack_data,
        pos: 0,
        initial_delay: None,
        block_on_empty: true,
        shutdown_rx: Some(shutdown_rx),
        fail_with: None,
    };
    let mut writer = MockWriter::new(capture.clone());
    writer.error_after = Some(1); // fail on 2nd write (publish)
    writer.shutdown_tx = Some(shutdown_tx);

    let transport = MockTransport { reader, writer };
    let handler = MockHandler::new();

    let client = Client::connect(test_connect_opts(), handler, session.clone(), transport).unwrap();

    let msg = PublishMessage::new("t", Bytes::from("d")).qos(QoS::AtLeastOnce);
    let result = client.publish(&msg);
    assert!(result.is_err(), "publish should fail due to write error");

    // pkid should be released — we can still alloc from the 2-slot window
    let pkid = session.alloc_pkid();
    assert!(pkid.is_some(), "pkid should be released after write failure");

    client.disconnect(Some(Duration::from_secs(1)));
}

#[test]
fn publish_encodes_retain_flag_correctly() {
    let (transport, capture) = mock_transport(connack_accepted());
    let handler = MockHandler::new();
    let session = Session::new();

    let client = Client::connect(test_connect_opts(), handler, session, transport).unwrap();

    let msg = PublishMessage::new("t", Bytes::from("d"))
        .qos(QoS::AtMostOnce)
        .retain(true);
    client.publish(&msg).unwrap();

    client.disconnect(Some(Duration::from_secs(1)));

    let packets = decode_all_packets(&capture.lock().unwrap());
    let publish = packets.iter().find(|p| matches!(p, codec::Packet::Publish(_)));
    match publish {
        Some(codec::Packet::Publish(p)) => {
            assert!(p.retain, "retain flag should be true");
        }
        _ => panic!("expected PUBLISH in captured packets"),
    }
}
