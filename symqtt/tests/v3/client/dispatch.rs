use std::time::Duration;

use bytes::Bytes;
use symqtt::v3::{Client, Session};
use symqtt_codec::v3 as codec;

use super::common::{
    MockHandler, connack_accepted, connack_session_present, decode_all_packets, encode_packet, mock_transport,
    mock_transport_eof, test_connect_opts,
};

#[test]
fn inbound_qos0_publish_delivered_to_handler() {
    let inbound_publish = codec::Packet::Publish(codec::Publish {
        dup: false,
        qos: symqtt_codec::QoS::AtMostOnce,
        retain: false,
        topic: "t".to_string(),
        pkid: None,
        payload: Bytes::from("hello"),
    });
    let mut broker_data = connack_accepted();
    broker_data.extend(encode_packet(&inbound_publish));

    let (transport, _capture) = mock_transport(broker_data);
    let handler = MockHandler::new();
    let session = Session::new();

    let client = Client::connect(test_connect_opts(), handler.clone(), session, transport).unwrap();
    std::thread::sleep(Duration::from_millis(50));

    let pubs = handler.publishes.lock().unwrap();
    assert_eq!(pubs.len(), 1);
    assert_eq!(pubs[0].topic, "t");
    assert_eq!(pubs[0].payload, Bytes::from("hello"));

    drop(pubs);
    client.disconnect(Some(Duration::from_secs(1)));
}

#[test]
fn inbound_qos1_publish_delivered_then_puback_sent() {
    let inbound = codec::Packet::Publish(codec::Publish {
        dup: false,
        qos: symqtt_codec::QoS::AtLeastOnce,
        retain: false,
        topic: "t".to_string(),
        pkid: Some(1),
        payload: Bytes::from("data"),
    });
    let mut broker_data = connack_accepted();
    broker_data.extend(encode_packet(&inbound));

    let (transport, capture) = mock_transport(broker_data);
    let handler = MockHandler::new();
    let session = Session::new();

    let client = Client::connect(test_connect_opts(), handler.clone(), session, transport).unwrap();
    std::thread::sleep(Duration::from_millis(50));

    let pubs = handler.publishes.lock().unwrap();
    assert_eq!(pubs.len(), 1);
    assert_eq!(pubs[0].topic, "t");
    drop(pubs);

    client.disconnect(Some(Duration::from_secs(1)));

    let packets = decode_all_packets(&capture.lock().unwrap());
    let puback = packets.iter().find(|p| matches!(p, codec::Packet::PubAck(_)));
    match puback {
        Some(codec::Packet::PubAck(a)) => assert_eq!(a.pkid, 1),
        _ => panic!("expected PUBACK in captured packets: {packets:?}"),
    }
}

#[test]
fn inbound_qos2_publish_delivered_then_pubrec_sent() {
    let inbound = codec::Packet::Publish(codec::Publish {
        dup: false,
        qos: symqtt_codec::QoS::ExactlyOnce,
        retain: false,
        topic: "t".to_string(),
        pkid: Some(1),
        payload: Bytes::from("data"),
    });
    let mut broker_data = connack_accepted();
    broker_data.extend(encode_packet(&inbound));

    let (transport, capture) = mock_transport(broker_data);
    let handler = MockHandler::new();
    let session = Session::new();

    let client = Client::connect(test_connect_opts(), handler.clone(), session, transport).unwrap();
    std::thread::sleep(Duration::from_millis(50));

    let pubs = handler.publishes.lock().unwrap();
    assert_eq!(pubs.len(), 1);
    drop(pubs);

    client.disconnect(Some(Duration::from_secs(1)));

    let packets = decode_all_packets(&capture.lock().unwrap());
    let pubrec = packets.iter().find(|p| matches!(p, codec::Packet::PubRec(_)));
    match pubrec {
        Some(codec::Packet::PubRec(r)) => assert_eq!(r.pkid, 1),
        _ => panic!("expected PUBREC in captured packets: {packets:?}"),
    }
}

#[test]
fn inbound_qos2_duplicate_not_delivered_to_handler_twice() {
    let inbound = codec::Packet::Publish(codec::Publish {
        dup: false,
        qos: symqtt_codec::QoS::ExactlyOnce,
        retain: false,
        topic: "t".to_string(),
        pkid: Some(1),
        payload: Bytes::from("data"),
    });
    let inbound_dup = codec::Packet::Publish(codec::Publish {
        dup: true,
        qos: symqtt_codec::QoS::ExactlyOnce,
        retain: false,
        topic: "t".to_string(),
        pkid: Some(1),
        payload: Bytes::from("data"),
    });
    let mut broker_data = connack_accepted();
    broker_data.extend(encode_packet(&inbound));
    broker_data.extend(encode_packet(&inbound_dup));

    let (transport, capture) = mock_transport(broker_data);
    let handler = MockHandler::new();
    let session = Session::new();

    let client = Client::connect(test_connect_opts(), handler.clone(), session, transport).unwrap();
    std::thread::sleep(Duration::from_millis(50));

    let pubs = handler.publishes.lock().unwrap();
    assert_eq!(pubs.len(), 1, "handler should only be called once for duplicate QoS 2");
    drop(pubs);

    client.disconnect(Some(Duration::from_secs(1)));

    let packets = decode_all_packets(&capture.lock().unwrap());
    let pubrec_count = packets.iter().filter(|p| matches!(p, codec::Packet::PubRec(_))).count();
    assert_eq!(pubrec_count, 2, "PUBREC should be sent for both original and dup");
}

#[test]
fn inbound_pubrel_releases_incoming_and_sends_pubcomp() {
    let inbound_pub = codec::Packet::Publish(codec::Publish {
        dup: false,
        qos: symqtt_codec::QoS::ExactlyOnce,
        retain: false,
        topic: "t".to_string(),
        pkid: Some(1),
        payload: Bytes::from("data"),
    });
    let pubrel = codec::Packet::PubRel(codec::PubRel { pkid: 1 });

    let mut broker_data = connack_accepted();
    broker_data.extend(encode_packet(&inbound_pub));
    broker_data.extend(encode_packet(&pubrel));

    let (transport, capture) = mock_transport(broker_data);
    let handler = MockHandler::new();
    let session = Session::new();

    let client = Client::connect(test_connect_opts(), handler, session, transport).unwrap();
    std::thread::sleep(Duration::from_millis(50));
    client.disconnect(Some(Duration::from_secs(1)));

    let packets = decode_all_packets(&capture.lock().unwrap());
    let pubrec = packets.iter().find(|p| matches!(p, codec::Packet::PubRec(_)));
    let pubcomp = packets.iter().find(|p| matches!(p, codec::Packet::PubComp(_)));

    assert!(pubrec.is_some(), "should have sent PUBREC: {packets:?}");
    assert!(
        matches!(pubcomp, Some(codec::Packet::PubComp(c)) if c.pkid == 1),
        "should have sent PUBCOMP(1): {packets:?}"
    );
}

#[test]
fn inbound_puback_resolves_pending_publish_token() {
    // Pre-allocate pkid=1 and track publish in session BEFORE connecting,
    // so the read thread finds the tracker when it processes PUBACK.
    let session = Session::new();
    let pkid = session.alloc_pkid().unwrap();
    assert_eq!(pkid, 1);
    let publish = codec::Publish {
        dup: false,
        qos: symqtt_codec::QoS::AtLeastOnce,
        retain: false,
        topic: "t".to_string(),
        pkid: Some(1),
        payload: Bytes::from("d"),
    };
    let rx = session.track_publish(pkid, publish);

    let puback = codec::Packet::PubAck(codec::PubAck { pkid: 1 });
    let mut broker_data = connack_session_present();
    broker_data.extend(encode_packet(&puback));

    let (transport, _capture) = mock_transport(broker_data);
    let handler = MockHandler::new();

    let _client = Client::connect(test_connect_opts(), handler, session, transport).unwrap();

    // Wait for read thread to process
    std::thread::sleep(Duration::from_millis(50));

    let result = rx.try_recv();
    assert!(
        matches!(result, Ok(symqtt::v3::AckResult::Success)),
        "token should resolve to Success, got: {result:?}"
    );

    _client.disconnect(Some(Duration::from_secs(1)));
}

#[test]
fn inbound_suback_resolves_pending_subscribe_token() {
    // Pre-allocate pkid=1 and track sub in session BEFORE connecting,
    // so the read thread finds the tracker when it processes SUBACK.
    let session = Session::new();
    let pkid = session.alloc_pkid().unwrap();
    assert_eq!(pkid, 1);
    let rx = session.track_sub(pkid);

    let suback = codec::Packet::SubAck(codec::SubAck {
        pkid: 1,
        return_codes: vec![codec::SubscribeReturnCode::Success(symqtt_codec::QoS::AtLeastOnce)],
    });
    let mut broker_data = connack_session_present();
    broker_data.extend(encode_packet(&suback));

    let (transport, _capture) = mock_transport(broker_data);
    let handler = MockHandler::new();

    let _client = Client::connect(test_connect_opts(), handler, session, transport).unwrap();

    std::thread::sleep(Duration::from_millis(50));

    let result = rx.try_recv();
    match result {
        Ok(symqtt::v3::AckResult::SubAck(codes)) => {
            assert_eq!(
                codes,
                vec![codec::SubscribeReturnCode::Success(symqtt_codec::QoS::AtLeastOnce)]
            );
        }
        other => panic!("expected SubAck(codes), got: {other:?}"),
    }

    _client.disconnect(Some(Duration::from_secs(1)));
}

#[test]
fn inbound_unsuback_resolves_pending_unsubscribe_token() {
    // Pre-allocate pkid=1 and track sub in session BEFORE connecting,
    // so the read thread finds the tracker when it processes UNSUBACK.
    let session = Session::new();
    let pkid = session.alloc_pkid().unwrap();
    assert_eq!(pkid, 1);
    let rx = session.track_sub(pkid);

    let unsuback = codec::Packet::UnsubAck(codec::UnsubAck { pkid: 1 });
    let mut broker_data = connack_session_present();
    broker_data.extend(encode_packet(&unsuback));

    let (transport, _capture) = mock_transport(broker_data);
    let handler = MockHandler::new();

    let _client = Client::connect(test_connect_opts(), handler, session, transport).unwrap();

    std::thread::sleep(Duration::from_millis(50));

    let result = rx.try_recv();
    assert!(
        matches!(result, Ok(symqtt::v3::AckResult::Success)),
        "token should resolve to Success, got: {result:?}"
    );

    _client.disconnect(Some(Duration::from_secs(1)));
}

#[test]
fn inbound_malformed_bytes_terminates_connection() {
    let mut broker_data = connack_accepted();
    broker_data.extend_from_slice(&[0xFF, 0xFF, 0xFF, 0xFF]);

    let (transport, _capture) = mock_transport_eof(broker_data);
    let handler = MockHandler::new();
    let session = Session::new();

    let client = Client::connect(test_connect_opts(), handler.clone(), session, transport).unwrap();
    std::thread::sleep(Duration::from_millis(50));

    assert!(!client.is_connected(), "should be disconnected after malformed data");

    let discs = handler.disconnects.lock().unwrap();
    assert!(!discs.is_empty(), "on_disconnect should have been called");
}
