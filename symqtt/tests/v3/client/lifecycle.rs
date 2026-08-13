use std::time::Duration;

use bytes::Bytes;
use symqtt::v3::{Client, PublishMessage, QoS, Session};
use symqtt_codec::v3 as codec;

use super::common::{
    MockHandler, connack_accepted, connack_session_present, decode_all_packets, encode_packet, mock_transport,
    mock_transport_eof, test_connect_opts,
};

#[test]
fn drop_sends_disconnect_packet_to_broker() {
    let (transport, capture) = mock_transport(connack_accepted());
    let handler = MockHandler::new();
    let session = Session::new();

    let client = Client::connect(test_connect_opts(), handler.clone(), session, transport).unwrap();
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
fn disconnect_sends_disconnect_packet_to_broker() {
    let (transport, capture) = mock_transport(connack_accepted());
    let handler = MockHandler::new();
    let session = Session::new();

    let client = Client::connect(test_connect_opts(), handler, session, transport).unwrap();
    client.disconnect(Some(Duration::from_secs(1)));

    let packets = decode_all_packets(&capture.lock().unwrap());
    let last = packets.last();
    assert!(
        matches!(last, Some(codec::Packet::Disconnect(_))),
        "last packet should be DISCONNECT: {packets:?}"
    );
}

#[test]
fn disconnect_wakes_all_pending_tokens_with_error() {
    let (transport, _capture) = mock_transport(connack_accepted());
    let handler = MockHandler::new();
    let session = Session::new();

    let client = Client::connect(test_connect_opts(), handler, session, transport).unwrap();

    let msg = PublishMessage::new("t", Bytes::from("d")).qos(QoS::AtLeastOnce);
    let token = client.publish(&msg).unwrap().unwrap();

    client.disconnect(Some(Duration::from_secs(1)));

    let result = token.try_recv();
    match result {
        Some(Err(symqtt::v3::Error::Disconnected)) => {}
        other => panic!("expected Some(Err(Disconnected)), got: {other:?}"),
    }
}

#[test]
fn disconnect_marks_client_as_not_connected() {
    let (transport, _capture) = mock_transport(connack_accepted());
    let handler = MockHandler::new();
    let session = Session::new();

    let client = Client::connect(test_connect_opts(), handler, session, transport).unwrap();
    assert!(client.is_connected());
    client.disconnect(Some(Duration::from_secs(1)));
    assert!(!client.is_connected());
}

#[test]
fn disconnect_called_twice_does_not_panic() {
    let (transport, _capture) = mock_transport(connack_accepted());
    let handler = MockHandler::new();
    let session = Session::new();

    let client = Client::connect(test_connect_opts(), handler, session, transport).unwrap();
    client.disconnect(Some(Duration::from_secs(1)));
    client.disconnect(Some(Duration::from_secs(1)));
    assert!(!client.is_connected());
}

#[test]
fn remote_eof_triggers_handler_on_disconnect() {
    let (transport, _capture) = mock_transport_eof(connack_accepted());
    let handler = MockHandler::new();
    let session = Session::new();

    let client = Client::connect(test_connect_opts(), handler.clone(), session, transport).unwrap();
    std::thread::sleep(Duration::from_millis(200));

    assert!(!client.is_connected());
    let discs = handler.disconnects.lock().unwrap();
    assert!(!discs.is_empty(), "on_disconnect should have been called on EOF");
}

#[test]
fn remote_eof_preserves_session_for_reconnect() {
    let session = Session::new();
    let pkid = session.alloc_pkid().unwrap();
    let publish = codec::Publish {
        dup: false,
        qos: symqtt_codec::QoS::AtLeastOnce,
        retain: false,
        topic: "a".to_string(),
        pkid: Some(pkid),
        payload: Bytes::from("x"),
    };
    let _rx = session.track_publish(pkid, publish);

    let (transport, _capture) = mock_transport_eof(connack_session_present());
    let handler = MockHandler::new();

    let client = Client::connect(test_connect_opts(), handler, session.clone(), transport).unwrap();
    std::thread::sleep(Duration::from_millis(100));
    assert!(!client.is_connected());

    let retransmits = session.on_connect(true);
    assert!(
        !retransmits.is_empty(),
        "session should preserve inflight for reconnect"
    );
}

#[test]
fn keepalive_sends_pingreq_after_idle_period() {
    let mut broker_data = connack_accepted();
    broker_data.extend(encode_packet(&codec::Packet::PingResp(codec::PingResp)));

    let (transport, capture) = mock_transport(broker_data);
    let handler = MockHandler::new();
    let session = Session::new();

    let mut opts = test_connect_opts();
    // Use 1 second so as_secs() > 0 triggers the keepalive thread,
    // but the Pinger internally uses the full Duration for scheduling.
    opts.keep_alive = Duration::from_secs(1);
    opts.ping_timeout = Some(Duration::from_secs(3));

    let client = Client::connect(opts, handler, session, transport).unwrap();
    // Wait for keepalive to fire (slightly over 1s)
    std::thread::sleep(Duration::from_millis(1200));
    client.disconnect(Some(Duration::from_secs(1)));

    let packets = decode_all_packets(&capture.lock().unwrap());
    let has_pingreq = packets.iter().any(|p| matches!(p, codec::Packet::PingReq(_)));
    assert!(has_pingreq, "should have sent PINGREQ after idle: {packets:?}");
}

#[test]
fn pingresp_keeps_connection_alive() {
    let mut broker_data = connack_accepted();
    for _ in 0..5 {
        broker_data.extend(encode_packet(&codec::Packet::PingResp(codec::PingResp)));
    }

    let (transport, _capture) = mock_transport(broker_data);
    let handler = MockHandler::new();
    let session = Session::new();

    let mut opts = test_connect_opts();
    opts.keep_alive = Duration::from_secs(1);
    opts.ping_timeout = Some(Duration::from_secs(2));

    let client = Client::connect(opts, handler, session, transport).unwrap();
    // After 1.5s, one ping should have been sent and responded to
    std::thread::sleep(Duration::from_millis(1500));
    assert!(client.is_connected(), "connection should still be alive with PINGRESPs");

    client.disconnect(Some(Duration::from_secs(1)));
}

#[test]
fn missing_pingresp_terminates_with_ping_timeout() {
    // No PINGRESP in broker_data — just CONNACK, then block
    let (transport, _capture) = mock_transport(connack_accepted());
    let handler = MockHandler::new();
    let session = Session::new();

    let mut opts = test_connect_opts();
    opts.keep_alive = Duration::from_secs(1);
    opts.ping_timeout = Some(Duration::from_secs(1));

    let client = Client::connect(opts, handler.clone(), session, transport).unwrap();
    // Wait for keepalive (1s) + ping_timeout (1s) + buffer
    std::thread::sleep(Duration::from_millis(2500));

    assert!(!client.is_connected(), "should be disconnected due to ping timeout");

    let discs = handler.disconnects.lock().unwrap();
    let has_ping_timeout = discs
        .iter()
        .any(|msg| msg.contains("ping timeout") || msg.contains("PingTimeout"));
    assert!(has_ping_timeout, "on_disconnect should report PingTimeout: {discs:?}");
}

#[test]
fn keepalive_zero_disables_ping_thread() {
    let (transport, capture) = mock_transport(connack_accepted());
    let handler = MockHandler::new();
    let session = Session::new();

    let mut opts = test_connect_opts();
    opts.keep_alive = Duration::from_secs(0);

    let client = Client::connect(opts, handler, session, transport).unwrap();
    std::thread::sleep(Duration::from_millis(100));
    client.disconnect(Some(Duration::from_secs(1)));

    let packets = decode_all_packets(&capture.lock().unwrap());
    let has_pingreq = packets.iter().any(|p| matches!(p, codec::Packet::PingReq(_)));
    assert!(!has_pingreq, "no PINGREQ should be sent when keep_alive=0: {packets:?}");
}
