use std::time::Duration;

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
