//! Integration tests: v3 packet encode → decode roundtrip and framing behavior

use bytes::{Bytes, BytesMut};
use symqtt_codec::QoS;
use symqtt_codec::v3::*;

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
            clean_session: true,
            keep_alive: 60,
            client_id: "integration-test".to_owned(),
            will: Some(Will {
                topic: "will/t".to_owned(),
                message: Bytes::from_static(b"bye"),
                qos: QoS::AtLeastOnce,
                retain: false,
            }),
            username: Some("user".to_owned()),
            password: Some(Bytes::from_static(b"pass")),
        }),
        Packet::ConnAck(ConnAck {
            session_present: true,
            return_code: ConnectReturnCode::Accepted,
        }),
        Packet::Publish(Publish {
            dup: false,
            qos: QoS::AtMostOnce,
            retain: true,
            topic: "sensor/temp".to_owned(),
            pkid: None,
            payload: Bytes::from_static(b"22.5"),
        }),
        Packet::Publish(Publish {
            dup: true,
            qos: QoS::ExactlyOnce,
            retain: false,
            topic: "cmd".to_owned(),
            pkid: Some(1000),
            payload: Bytes::from_static(b"reboot"),
        }),
        Packet::PubAck(PubAck { pkid: 1 }),
        Packet::PubRec(PubRec { pkid: 2 }),
        Packet::PubRel(PubRel { pkid: 3 }),
        Packet::PubComp(PubComp { pkid: 4 }),
        Packet::Subscribe(Subscribe {
            pkid: 10,
            filters: vec![
                SubscribeFilter {
                    topic: "a/+".to_owned(),
                    qos: QoS::AtLeastOnce,
                },
                SubscribeFilter {
                    topic: "b/#".to_owned(),
                    qos: QoS::ExactlyOnce,
                },
            ],
        }),
        Packet::SubAck(SubAck {
            pkid: 10,
            return_codes: vec![
                SubscribeReturnCode::Success(QoS::AtLeastOnce),
                SubscribeReturnCode::Failure,
            ],
        }),
        Packet::Unsubscribe(Unsubscribe {
            pkid: 20,
            topics: vec!["a/+".to_owned(), "b/#".to_owned()],
        }),
        Packet::UnsubAck(UnsubAck { pkid: 20 }),
        Packet::PingReq(PingReq),
        Packet::PingResp(PingResp),
        Packet::Disconnect(Disconnect),
    ];

    for pkt in &packets {
        roundtrip(pkt);
    }
}

#[test]
fn partial_packet_returns_none() {
    let mut full = BytesMut::new();
    Packet::Subscribe(Subscribe {
        pkid: 1,
        filters: vec![SubscribeFilter {
            topic: "long/topic/path".to_owned(),
            qos: QoS::AtLeastOnce,
        }],
    })
    .encode(&mut full)
    .unwrap();

    let total_len = full.len();

    // Feed one byte at a time until we get a complete packet
    let mut partial = BytesMut::new();
    for i in 0..total_len {
        partial.extend_from_slice(&full[i..i + 1]);
        let result = Packet::decode(&mut partial);
        if i < total_len - 1 {
            // Not enough data yet
            assert_eq!(result.unwrap(), None, "byte {i} should not decode");
        } else {
            // Last byte completes the packet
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
    Packet::Disconnect(Disconnect).encode(&mut buf).unwrap();

    assert_eq!(Packet::decode(&mut buf).unwrap(), Some(Packet::PingReq(PingReq)));
    assert_eq!(Packet::decode(&mut buf).unwrap(), Some(Packet::PingResp(PingResp)));
    assert_eq!(Packet::decode(&mut buf).unwrap(), Some(Packet::Disconnect(Disconnect)));
    assert_eq!(Packet::decode(&mut buf).unwrap(), None); // empty
}

#[test]
fn encode_error_leaves_buffer_intact() {
    let mut buf = BytesMut::new();
    buf.extend_from_slice(b"existing-data");
    let original_len = buf.len();

    // Invalid: QoS0 with pkid
    let bad = Packet::Publish(Publish {
        dup: false,
        qos: QoS::AtMostOnce,
        retain: false,
        topic: "t".to_owned(),
        pkid: Some(1),
        payload: Bytes::new(),
    });
    assert!(bad.encode(&mut buf).is_err());
    assert_eq!(buf.len(), original_len, "buffer restored on error");
}
