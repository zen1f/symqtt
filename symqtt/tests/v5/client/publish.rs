use std::time::Duration;

use bytes::Bytes;
use symqtt::v5::{Client, PublishMessage, Session};
use symqtt_codec::QoS;
use symqtt_codec::v5::{self as codec, ReasonCode};

use super::common::*;

#[test]
fn publish_qos0_fire_and_forget() {
    let broker_data = connack_success();
    let (transport, capture) = mock_transport(broker_data);
    let handler = MockHandler::new();
    let session = Session::new();
    let opts = test_connect_opts();

    let client = Client::connect(opts, handler, session, transport).unwrap();

    let msg = PublishMessage::new("test/topic", Bytes::from("hello")).qos(QoS::AtMostOnce);
    let result = client.publish(&msg).unwrap();
    assert!(result.is_none()); // QoS 0 returns no token

    client.disconnect(ReasonCode::Success, Some(Duration::from_secs(1)));

    // Verify a PUBLISH was sent
    let raw = capture.lock().unwrap().clone();
    let packets = decode_all_packets(&raw);
    assert!(packets.iter().any(|p| matches!(p, codec::Packet::Publish(_))));
}

#[test]
fn publish_qos1_with_puback() {
    let puback = encode_packet(&codec::Packet::PubAck(codec::PubAck {
        pkid: 1,
        reason_code: ReasonCode::Success,
        properties: codec::PubAckProperties::default(),
    }));
    let connack = connack_success();
    let pause_at = connack.len();
    let mut broker_data = connack;
    broker_data.extend(puback);
    let (transport, _capture) = mock_transport_with_pause(broker_data, Some(pause_at));
    let handler = MockHandler::new();
    let session = Session::new();
    let opts = test_connect_opts();

    let client = Client::connect(opts, handler, session, transport).unwrap();

    let msg = PublishMessage::new("test/topic", Bytes::from("hello")).qos(QoS::AtLeastOnce);
    let token = client.publish(&msg).unwrap().unwrap();
    token.wait_timeout(Duration::from_secs(1)).unwrap();

    client.disconnect(ReasonCode::Success, Some(Duration::from_secs(1)));
}

#[test]
fn publish_returns_reason_code_and_properties() {
    let puback = encode_packet(&codec::Packet::PubAck(codec::PubAck {
        pkid: 1,
        reason_code: ReasonCode::NoMatchingSubscribers,
        properties: codec::PubAckProperties {
            reason_string: Some("no subs".to_string()),
            ..Default::default()
        },
    }));
    let connack = connack_success();
    let pause_at = connack.len();
    let mut broker_data = connack;
    broker_data.extend(puback);
    let (transport, _capture) = mock_transport_with_pause(broker_data, Some(pause_at));
    let handler = MockHandler::new();
    let session = Session::new();
    let opts = test_connect_opts();

    let client = Client::connect(opts, handler, session, transport).unwrap();

    let msg = PublishMessage::new("test/topic", Bytes::from("hello")).qos(QoS::AtLeastOnce);
    let detail = client
        .publish(&msg)
        .unwrap()
        .unwrap()
        .wait_timeout(Duration::from_secs(1))
        .unwrap();

    assert_eq!(detail.reason_code, ReasonCode::NoMatchingSubscribers);
    assert_eq!(detail.properties.reason_string, Some("no subs".to_string()));

    client.disconnect(ReasonCode::Success, Some(Duration::from_secs(1)));
}

#[test]
fn publish_window_full_returns_error() {
    let broker_data = connack_with_props(codec::ConnAckProperties {
        receive_maximum: Some(1),
        ..Default::default()
    });
    let (transport, _capture) = mock_transport(broker_data);
    let handler = MockHandler::new();
    let session = Session::new();
    let opts = test_connect_opts();

    let client = Client::connect(opts, handler, session, transport).unwrap();

    // First QoS 1 publish should succeed
    let msg = PublishMessage::new("a", Bytes::from("1")).qos(QoS::AtLeastOnce);
    let _token = client.publish(&msg).unwrap();

    // Second should fail — window full
    let msg2 = PublishMessage::new("b", Bytes::from("2")).qos(QoS::AtLeastOnce);
    let result = client.publish(&msg2);
    assert!(result.is_err());
    assert!(result.unwrap_err().to_string().contains("window full"));

    client.disconnect(ReasonCode::Success, Some(Duration::from_secs(1)));
}

#[test]
fn publish_packet_too_large() {
    let broker_data = connack_with_props(codec::ConnAckProperties {
        maximum_packet_size: Some(10),
        ..Default::default()
    });
    let (transport, _capture) = mock_transport(broker_data);
    let handler = MockHandler::new();
    let session = Session::new();
    let opts = test_connect_opts();

    let client = Client::connect(opts, handler, session, transport).unwrap();

    let msg = PublishMessage::new("a/very/long/topic", Bytes::from("large payload data here")).qos(QoS::AtLeastOnce);
    let result = client.publish(&msg);
    assert!(result.is_err());
    assert!(result.unwrap_err().to_string().contains("packet too large"));

    client.disconnect(ReasonCode::Success, Some(Duration::from_secs(1)));
}

#[test]
fn publish_qos_not_supported() {
    let broker_data = connack_with_props(codec::ConnAckProperties {
        maximum_qos: Some(0),
        ..Default::default()
    });
    let (transport, _capture) = mock_transport(broker_data);
    let handler = MockHandler::new();
    let session = Session::new();
    let opts = test_connect_opts();

    let client = Client::connect(opts, handler, session, transport).unwrap();

    let msg = PublishMessage::new("test", Bytes::from("data")).qos(QoS::AtLeastOnce);
    let result = client.publish(&msg);
    assert!(result.is_err());
    assert!(result.unwrap_err().to_string().contains("qos not supported"));

    client.disconnect(ReasonCode::Success, Some(Duration::from_secs(1)));
}

#[test]
fn publish_retain_not_supported() {
    let broker_data = connack_with_props(codec::ConnAckProperties {
        retain_available: Some(0),
        ..Default::default()
    });
    let (transport, _capture) = mock_transport(broker_data);
    let handler = MockHandler::new();
    let session = Session::new();
    let opts = test_connect_opts();

    let client = Client::connect(opts, handler, session, transport).unwrap();

    let msg = PublishMessage::new("test", Bytes::from("data")).retain(true);
    let result = client.publish(&msg);
    assert!(result.is_err());
    assert!(result.unwrap_err().to_string().contains("retain not supported"));

    client.disconnect(ReasonCode::Success, Some(Duration::from_secs(1)));
}
