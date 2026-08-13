use symqtt::v5::Session;
use symqtt_codec::v5::{ConnAck, ConnAckProperties, PubAckProperties, PubCompProperties, ReasonCode};

#[test]
fn receive_maximum_window_default() {
    let session = Session::new();
    let pkid = session.alloc_pkid();
    assert!(pkid.is_some());
    session.release_pkid(pkid.unwrap());
}

#[test]
fn receive_maximum_strict_limit() {
    let session = Session::with_max_inflight(2);
    let p1 = session.alloc_pkid();
    let p2 = session.alloc_pkid();
    let p3 = session.alloc_pkid();
    assert!(p1.is_some());
    assert!(p2.is_some());
    assert!(p3.is_none());
}

#[test]
fn receive_maximum_1_strict() {
    let session = Session::with_max_inflight(1);
    let p1 = session.alloc_pkid();
    assert!(p1.is_some());
    let p2 = session.alloc_pkid();
    assert!(p2.is_none());
}

#[test]
fn on_connack_applies_server_props() {
    let session = Session::new();
    let connack = ConnAck {
        session_present: false,
        reason_code: ReasonCode::Success,
        properties: ConnAckProperties {
            receive_maximum: Some(10),
            maximum_packet_size: Some(1024),
            topic_alias_maximum: Some(5),
            maximum_qos: Some(1),
            retain_available: Some(0),
            server_keep_alive: Some(30),
            assigned_client_identifier: Some("assigned-id".to_string()),
            ..Default::default()
        },
    };

    let _ = session.on_connack(&connack);
    let props = session.server_properties();

    assert_eq!(props.receive_maximum, 10);
    assert_eq!(props.maximum_packet_size, 1024);
    assert_eq!(props.topic_alias_maximum, 5);
    assert_eq!(props.maximum_qos, symqtt_codec::QoS::AtLeastOnce);
    assert!(!props.retain_available);
    assert_eq!(props.server_keep_alive, Some(30));
    assert_eq!(props.assigned_client_id, Some("assigned-id".to_string()));
}

#[test]
fn on_connack_shrinks_window() {
    let session = Session::new();
    let connack = ConnAck {
        session_present: false,
        reason_code: ReasonCode::Success,
        properties: ConnAckProperties {
            receive_maximum: Some(2),
            ..Default::default()
        },
    };
    session.on_connack(&connack);

    let p1 = session.alloc_pkid();
    let p2 = session.alloc_pkid();
    let p3 = session.alloc_pkid();
    assert!(p1.is_some());
    assert!(p2.is_some());
    assert!(p3.is_none());
}

#[test]
fn reason_code_propagation_puback() {
    use std::time::Duration;

    use symqtt_codec::v5::Publish;

    let session = Session::with_max_inflight(16);
    let pkid = session.alloc_pkid().unwrap();

    let publish = Publish {
        dup: false,
        qos: symqtt_codec::QoS::AtLeastOnce,
        retain: false,
        topic: "test".to_string(),
        pkid: Some(pkid),
        properties: Default::default(),
        payload: bytes::Bytes::new(),
    };
    let rx = session.track_publish(pkid, publish);

    session
        .on_puback(
            pkid,
            ReasonCode::NoMatchingSubscribers,
            PubAckProperties {
                reason_string: Some("no subscribers".to_string()),
                ..Default::default()
            },
        )
        .unwrap();

    let result = rx.recv_timeout(Duration::from_secs(1)).unwrap();
    match result {
        symqtt::v5::AckResult::Ack(rc, props) => {
            assert_eq!(rc, ReasonCode::NoMatchingSubscribers);
            assert_eq!(props.reason_string, Some("no subscribers".to_string()));
        }
        other => panic!("expected Ack, got {:?}", other),
    }
}

#[test]
fn pubrec_failure_completes_flow() {
    use std::time::Duration;

    use symqtt_codec::v5::Publish;

    let session = Session::with_max_inflight(16);
    let pkid = session.alloc_pkid().unwrap();

    let publish = Publish {
        dup: false,
        qos: symqtt_codec::QoS::ExactlyOnce,
        retain: false,
        topic: "test".to_string(),
        pkid: Some(pkid),
        properties: Default::default(),
        payload: bytes::Bytes::new(),
    };
    let rx = session.track_publish(pkid, publish);

    let should_send_pubrel = session.on_pubrec(pkid, ReasonCode::QuotaExceeded).unwrap();
    assert!(!should_send_pubrel);

    let result = rx.recv_timeout(Duration::from_secs(1)).unwrap();
    match result {
        symqtt::v5::AckResult::Ack(rc, _) => {
            assert_eq!(rc, ReasonCode::QuotaExceeded);
        }
        other => panic!("expected Ack, got {:?}", other),
    }
}

#[test]
fn qos2_full_flow() {
    use std::time::Duration;

    use symqtt_codec::v5::Publish;

    let session = Session::with_max_inflight(16);
    let pkid = session.alloc_pkid().unwrap();

    let publish = Publish {
        dup: false,
        qos: symqtt_codec::QoS::ExactlyOnce,
        retain: false,
        topic: "test".to_string(),
        pkid: Some(pkid),
        properties: Default::default(),
        payload: bytes::Bytes::new(),
    };
    let rx = session.track_publish(pkid, publish);

    // PUBREC success → should send PUBREL
    let should_send_pubrel = session.on_pubrec(pkid, ReasonCode::Success).unwrap();
    assert!(should_send_pubrel);

    // PUBCOMP
    session
        .on_pubcomp(pkid, ReasonCode::Success, PubCompProperties::default())
        .unwrap();

    let result = rx.recv_timeout(Duration::from_secs(1)).unwrap();
    match result {
        symqtt::v5::AckResult::Ack(rc, _) => {
            assert_eq!(rc, ReasonCode::Success);
        }
        other => panic!("expected Ack, got {:?}", other),
    }
}

#[test]
fn incoming_dedup() {
    let session = Session::new();
    assert!(!session.track_incoming(1));
    assert!(session.track_incoming(1)); // duplicate
    session.release_incoming(1).unwrap();
    assert!(!session.track_incoming(1)); // no longer duplicate
}
