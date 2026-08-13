//! Integration tests: v5 packet encode → decode roundtrip and framing behavior

use bytes::{Bytes, BytesMut};
use symqtt_codec::QoS;
use symqtt_codec::v5::*;

/// Encode then decode and assert equality
fn roundtrip(packet: &Packet) {
    let mut buf = BytesMut::new();
    packet.encode(&mut buf).unwrap();
    let decoded = Packet::decode(&mut buf).unwrap().expect("complete packet");
    assert_eq!(&decoded, packet);
    assert!(buf.is_empty(), "all bytes consumed");
}

#[test]
fn all_packet_types_roundtrip() {
    let packets: Vec<Packet> = vec![
        Packet::Connect(Connect {
            clean_start: true,
            keep_alive: 120,
            properties: ConnectProperties {
                session_expiry_interval: Some(300),
                receive_maximum: Some(65535),
                maximum_packet_size: None,
                topic_alias_maximum: Some(10),
                request_response_information: None,
                request_problem_information: Some(1),
                user_properties: vec![("env".to_owned(), "prod".to_owned())],
                authentication_method: None,
                authentication_data: None,
            },
            client_id: "v5-client".to_owned(),
            will: Some(Will {
                properties: WillProperties {
                    will_delay_interval: Some(10),
                    payload_format_indicator: Some(1),
                    message_expiry_interval: Some(60),
                    content_type: Some("text/plain".to_owned()),
                    response_topic: None,
                    correlation_data: None,
                    user_properties: vec![],
                },
                topic: "will/v5".to_owned(),
                payload: Bytes::from_static(b"offline"),
                qos: QoS::AtLeastOnce,
                retain: true,
            }),
            username: Some("admin".to_owned()),
            password: Some(Bytes::from_static(b"secret")),
        }),
        Packet::ConnAck(ConnAck {
            session_present: false,
            reason_code: ReasonCode::Success,
            properties: ConnAckProperties {
                receive_maximum: Some(100),
                maximum_qos: Some(2),
                retain_available: Some(1),
                topic_alias_maximum: Some(20),
                server_keep_alive: Some(60),
                ..Default::default()
            },
        }),
        Packet::Publish(Publish {
            dup: false,
            qos: QoS::AtMostOnce,
            retain: false,
            topic: "data/stream".to_owned(),
            pkid: None,
            properties: PublishProperties {
                payload_format_indicator: Some(1),
                message_expiry_interval: Some(3600),
                topic_alias: Some(1),
                content_type: Some("application/json".to_owned()),
                ..Default::default()
            },
            payload: Bytes::from_static(b"{\"value\":42}"),
        }),
        Packet::Publish(Publish {
            dup: true,
            qos: QoS::ExactlyOnce,
            retain: true,
            topic: "cmd/exec".to_owned(),
            pkid: Some(500),
            properties: PublishProperties {
                subscription_identifiers: vec![1, 2],
                user_properties: vec![("trace".to_owned(), "abc123".to_owned())],
                ..Default::default()
            },
            payload: Bytes::from_static(b"run"),
        }),
        Packet::PubAck(PubAck {
            pkid: 1,
            reason_code: ReasonCode::Success,
            properties: PubAckProperties::default(),
        }),
        Packet::PubRec(PubRec {
            pkid: 2,
            reason_code: ReasonCode::NoMatchingSubscribers,
            properties: PubRecProperties {
                reason_string: Some("no subscribers".to_owned()),
                user_properties: vec![],
            },
        }),
        Packet::PubRel(PubRel {
            pkid: 3,
            reason_code: ReasonCode::Success,
            properties: PubRelProperties::default(),
        }),
        Packet::PubComp(PubComp {
            pkid: 4,
            reason_code: ReasonCode::PacketIdentifierNotFound,
            properties: PubCompProperties::default(),
        }),
        Packet::Subscribe(Subscribe {
            pkid: 50,
            properties: SubscribeProperties {
                subscription_identifier: Some(999),
                user_properties: vec![],
            },
            filters: vec![
                SubscribeFilter {
                    topic: "a/+/c".to_owned(),
                    qos: QoS::ExactlyOnce,
                    no_local: true,
                    retain_as_published: true,
                    retain_handling: RetainHandling::DoNotSend,
                },
                SubscribeFilter {
                    topic: "b/#".to_owned(),
                    qos: QoS::AtLeastOnce,
                    no_local: false,
                    retain_as_published: false,
                    retain_handling: RetainHandling::SendAtSubscribeIfNew,
                },
            ],
        }),
        Packet::SubAck(SubAck {
            pkid: 50,
            properties: SubAckProperties::default(),
            reason_codes: vec![ReasonCode::GrantedQoS2, ReasonCode::GrantedQoS1],
        }),
        Packet::Unsubscribe(Unsubscribe {
            pkid: 60,
            properties: UnsubscribeProperties {
                user_properties: vec![("reason".to_owned(), "cleanup".to_owned())],
            },
            topics: vec!["a/+/c".to_owned(), "b/#".to_owned()],
        }),
        Packet::UnsubAck(UnsubAck {
            pkid: 60,
            properties: UnsubAckProperties::default(),
            reason_codes: vec![ReasonCode::Success, ReasonCode::NoSubscriptionExisted],
        }),
        Packet::PingReq(PingReq),
        Packet::PingResp(PingResp),
        Packet::Disconnect(Disconnect {
            reason_code: ReasonCode::Success,
            properties: DisconnectProperties::default(),
        }),
        Packet::Auth(Auth {
            status: AuthStatus::Continue,
            properties: AuthProperties {
                authentication_method: Some("SCRAM-SHA-256".to_owned()),
                authentication_data: Some(Bytes::from_static(b"client-first")),
                reason_string: None,
                user_properties: vec![],
            },
        }),
    ];

    for pkt in &packets {
        roundtrip(pkt);
    }
}

#[test]
fn partial_packet_returns_none() {
    let mut full = BytesMut::new();
    Packet::Connect(Connect {
        clean_start: true,
        keep_alive: 30,
        properties: ConnectProperties {
            session_expiry_interval: Some(3600),
            user_properties: vec![("k".to_owned(), "v".to_owned())],
            ..Default::default()
        },
        client_id: "partial-test".to_owned(),
        will: None,
        username: None,
        password: None,
    })
    .encode(&mut full)
    .unwrap();

    let total_len = full.len();

    // Feed one byte at a time
    let mut partial = BytesMut::new();
    for i in 0..total_len {
        partial.extend_from_slice(&full[i..i + 1]);
        let result = Packet::decode(&mut partial);
        if i < total_len - 1 {
            assert_eq!(result.unwrap(), None, "byte {i} should not decode");
        } else {
            assert!(result.unwrap().is_some(), "final byte should complete decode");
            assert!(partial.is_empty());
        }
    }
}

#[test]
fn multiple_packets_decoded_sequentially() {
    let mut buf = BytesMut::new();
    Packet::PingReq(PingReq).encode(&mut buf).unwrap();
    Packet::PingResp(PingResp).encode(&mut buf).unwrap();
    Packet::Disconnect(Disconnect {
        reason_code: ReasonCode::Success,
        properties: DisconnectProperties::default(),
    })
    .encode(&mut buf)
    .unwrap();

    assert_eq!(Packet::decode(&mut buf).unwrap(), Some(Packet::PingReq(PingReq)));
    assert_eq!(Packet::decode(&mut buf).unwrap(), Some(Packet::PingResp(PingResp)));
    let disc = Packet::decode(&mut buf).unwrap().unwrap();
    assert!(matches!(disc, Packet::Disconnect(_)));
    assert_eq!(Packet::decode(&mut buf).unwrap(), None);
}

#[test]
fn encoded_len_matches_actual() {
    let packets: Vec<Packet> = vec![
        Packet::PingReq(PingReq),
        Packet::PingResp(PingResp),
        Packet::PubAck(PubAck {
            pkid: 1,
            reason_code: ReasonCode::Success,
            properties: PubAckProperties::default(),
        }),
        Packet::Disconnect(Disconnect {
            reason_code: ReasonCode::ServerShuttingDown,
            properties: DisconnectProperties {
                reason_string: Some("bye".to_owned()),
                ..Default::default()
            },
        }),
        Packet::Auth(Auth {
            status: AuthStatus::Success,
            properties: AuthProperties::default(),
        }),
    ];

    for pkt in &packets {
        let mut buf = BytesMut::new();
        pkt.encode(&mut buf).unwrap();
        assert_eq!(buf.len(), pkt.encoded_len(), "encoded_len mismatch for {pkt:?}");
    }
}
