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

#[test]
fn reconnect_retransmits_inflight_without_stale_topic_alias() {
    let session = Session::new();
    let connack = connack_with_props(codec::ConnAckProperties {
        topic_alias_maximum: Some(10),
        ..Default::default()
    });
    let (transport, capture) = mock_transport(connack);
    let client = Client::connect(test_connect_opts(), MockHandler::new(), session.clone(), transport).unwrap();

    let msg = PublishMessage::new("sensors/temp", Bytes::from("42")).qos(QoS::AtLeastOnce);
    let _first = client.publish(&msg).unwrap();
    let _second = client.publish(&msg).unwrap();

    let first_conn = decode_all_packets(&capture.lock().unwrap());
    let original: Vec<_> = first_conn
        .iter()
        .filter_map(|p| match p {
            codec::Packet::Publish(p) => Some(p),
            _ => None,
        })
        .collect();
    assert_eq!(original.len(), 2, "expected two PUBLISH packets: {first_conn:?}");
    assert_eq!(original[0].topic, "sensors/temp");
    assert_eq!(original[0].properties.topic_alias, Some(1));
    assert_eq!(original[1].topic, "", "second publish should use empty topic + alias");
    assert_eq!(original[1].properties.topic_alias, Some(1));

    let reconnect_connack = encode_packet(&codec::Packet::ConnAck(codec::ConnAck {
        session_present: true,
        reason_code: ReasonCode::Success,
        properties: codec::ConnAckProperties {
            topic_alias_maximum: Some(10),
            ..Default::default()
        },
    }));
    let (transport2, capture2) = mock_transport(reconnect_connack);
    let client2 = Client::connect(test_connect_opts(), MockHandler::new(), session, transport2).unwrap();
    std::thread::sleep(Duration::from_millis(50));
    client2.disconnect(ReasonCode::Success, Some(Duration::from_secs(1)));

    let packets = decode_all_packets(&capture2.lock().unwrap());
    let retransmitted: Vec<_> = packets
        .iter()
        .filter_map(|p| match p {
            codec::Packet::Publish(p) => Some(p),
            _ => None,
        })
        .collect();
    assert_eq!(
        retransmitted.len(),
        2,
        "expected two retransmitted PUBLISH packets: {packets:?}"
    );
    for p in retransmitted {
        assert!(p.dup, "retransmit must have DUP=1");
        assert_eq!(p.topic, "sensors/temp");
        assert!(
            p.properties.topic_alias.is_none(),
            "reconnect must not replay a stale topic alias: {p:?}"
        );
    }

    client.disconnect(ReasonCode::Success, Some(Duration::from_secs(1)));
}

fn captured_publishes(capture: &SharedBuf) -> Vec<codec::Publish> {
    decode_all_packets(&capture.lock().unwrap())
        .into_iter()
        .filter_map(|p| match p {
            codec::Packet::Publish(p) => Some(p),
            _ => None,
        })
        .collect()
}

#[test]
fn publish_after_packet_too_large_resends_topic_with_alias() {
    let connack = connack_with_props(codec::ConnAckProperties {
        topic_alias_maximum: Some(10),
        maximum_packet_size: Some(200),
        ..Default::default()
    });
    let (transport, capture) = mock_transport(connack);
    let client = Client::connect(test_connect_opts(), MockHandler::new(), Session::new(), transport).unwrap();

    let big = PublishMessage::new("t/a", Bytes::from(vec![0u8; 500]));
    assert!(
        client
            .publish(&big)
            .unwrap_err()
            .to_string()
            .contains("packet too large")
    );
    client.publish(&PublishMessage::new("t/a", Bytes::from("x"))).unwrap();

    let sent = captured_publishes(&capture);
    assert_eq!(sent.len(), 1, "only the small PUBLISH reaches the wire: {sent:?}");
    assert_eq!(sent[0].topic, "t/a", "alias was never registered, topic must be sent");
    assert_eq!(sent[0].properties.topic_alias, Some(1));
    client.disconnect(ReasonCode::Success, Some(Duration::from_secs(1)));
}

#[test]
fn publish_after_window_full_resends_topic_with_alias() {
    let connack = connack_with_props(codec::ConnAckProperties {
        topic_alias_maximum: Some(10),
        receive_maximum: Some(1),
        ..Default::default()
    });
    let (transport, capture) = mock_transport(connack);
    let client = Client::connect(test_connect_opts(), MockHandler::new(), Session::new(), transport).unwrap();

    let _hold = client
        .publish(&PublishMessage::new("hold", Bytes::from("1")).qos(QoS::AtLeastOnce))
        .unwrap();
    let full = client.publish(&PublishMessage::new("t/b", Bytes::from("2")).qos(QoS::AtLeastOnce));
    assert!(full.unwrap_err().to_string().contains("window full"));
    client.publish(&PublishMessage::new("t/b", Bytes::from("3"))).unwrap();

    let sent = captured_publishes(&capture);
    assert_eq!(sent.len(), 2, "{sent:?}");
    let last = &sent[1];
    assert_eq!(last.topic, "t/b", "alias was never registered, topic must be sent");
    assert_eq!(last.properties.topic_alias, Some(2));
    client.disconnect(ReasonCode::Success, Some(Duration::from_secs(1)));
}

#[test]
fn concurrent_first_publish_registers_alias_before_reuse() {
    const THREADS: usize = 8;
    const TOPICS: usize = 10;
    for round in 0..20 {
        let connack = connack_with_props(codec::ConnAckProperties {
            topic_alias_maximum: Some(TOPICS as u16),
            ..Default::default()
        });
        let (transport, capture) = mock_transport(connack);
        let client = std::sync::Arc::new(
            Client::connect(test_connect_opts(), MockHandler::new(), Session::new(), transport).unwrap(),
        );
        let barrier = std::sync::Arc::new(std::sync::Barrier::new(THREADS));
        let workers: Vec<_> = (0..THREADS)
            .map(|_| {
                let client = client.clone();
                let barrier = barrier.clone();
                std::thread::spawn(move || {
                    for k in 0..TOPICS {
                        let topic = format!("c/{k}");
                        barrier.wait();
                        client.publish(&PublishMessage::new(&topic, Bytes::from("x"))).unwrap();
                    }
                })
            })
            .collect();
        for w in workers {
            w.join().unwrap();
        }

        // Wire order: an empty-topic PUBLISH must follow one that registered its alias
        let mut registered: std::collections::HashMap<u16, String> = std::collections::HashMap::new();
        for p in captured_publishes(&capture) {
            let alias = p.properties.topic_alias.expect("aliases enabled and table has room");
            if p.topic.is_empty() {
                assert!(
                    registered.contains_key(&alias),
                    "round {round}: alias {alias} used before registration"
                );
            } else if let Some(prev) = registered.insert(alias, p.topic.clone()) {
                assert_eq!(prev, p.topic, "round {round}: alias {alias} remapped");
            }
        }
        client.disconnect(ReasonCode::Success, Some(Duration::from_secs(1)));
    }
}
