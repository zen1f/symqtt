use std::time::Duration;

use symqtt::v5::{Client, Session, SubscribeFilter};
use symqtt_codec::QoS;
use symqtt_codec::v5::{self as codec, ReasonCode};

use super::common::*;

#[test]
fn subscribe_with_reason_codes() {
    let suback = encode_packet(&codec::Packet::SubAck(codec::SubAck {
        pkid: 1,
        properties: codec::SubAckProperties::default(),
        reason_codes: vec![ReasonCode::GrantedQoS1, ReasonCode::GrantedQoS2],
    }));
    let connack = connack_success();
    let pause_at = connack.len();
    let mut broker_data = connack;
    broker_data.extend(suback);
    let (transport, _capture) = mock_transport_with_pause(broker_data, Some(pause_at));
    let handler = MockHandler::new();
    let session = Session::new();
    let opts = test_connect_opts();

    let client = Client::connect(opts, handler, session, transport).unwrap();

    let filters = [
        SubscribeFilter::new("sensor/+", QoS::AtLeastOnce),
        SubscribeFilter::new("cmd/#", QoS::ExactlyOnce),
    ];
    let token = client.subscribe(&filters, None, None).unwrap();
    let codes = token.wait_timeout(Duration::from_secs(1)).unwrap();

    assert_eq!(codes, vec![ReasonCode::GrantedQoS1, ReasonCode::GrantedQoS2]);

    client.disconnect(ReasonCode::Success, Some(Duration::from_secs(1)));
}

#[test]
fn unsubscribe_with_reason_codes() {
    let unsuback = encode_packet(&codec::Packet::UnsubAck(codec::UnsubAck {
        pkid: 1,
        properties: codec::UnsubAckProperties::default(),
        reason_codes: vec![ReasonCode::Success],
    }));
    let connack = connack_success();
    let pause_at = connack.len();
    let mut broker_data = connack;
    broker_data.extend(unsuback);
    let (transport, _capture) = mock_transport_with_pause(broker_data, Some(pause_at));
    let handler = MockHandler::new();
    let session = Session::new();
    let opts = test_connect_opts();

    let client = Client::connect(opts, handler, session, transport).unwrap();

    let token = client.unsubscribe(&["sensor/+"], None, None).unwrap();
    let codes = token.wait_timeout(Duration::from_secs(1)).unwrap();

    assert_eq!(codes, vec![ReasonCode::Success]);

    client.disconnect(ReasonCode::Success, Some(Duration::from_secs(1)));
}
