//! Unit tests for Session state machine

use std::sync::mpsc::Receiver;

use bytes::Bytes;
use symqtt::v3::{AckResult, Publish, QoS, Retransmit, Session, SessionError, SubscribeReturnCode};

/// Create a Session with the given inflight window size
fn session(max: u16) -> Session {
    Session::with_max_inflight(max)
}

/// Build a QoS1 Publish and track it in the session
fn track_qos1(s: &Session, pkid: u16) -> Receiver<AckResult> {
    let publish = Publish {
        dup: false,
        qos: QoS::AtLeastOnce,
        retain: false,
        topic: format!("t/{pkid}"),
        pkid: Some(pkid),
        payload: Bytes::from("payload"),
    };
    s.track_publish(pkid, publish)
}

/// Build a QoS2 Publish and track it in the session
fn track_qos2(s: &Session, pkid: u16) -> Receiver<AckResult> {
    let publish = Publish {
        dup: false,
        qos: QoS::ExactlyOnce,
        retain: false,
        topic: format!("t/{pkid}"),
        pkid: Some(pkid),
        payload: Bytes::from("payload"),
    };
    s.track_publish(pkid, publish)
}

#[test]
fn pkid_first_alloc_returns_1() {
    let s = session(4);
    assert_eq!(s.alloc_pkid(), Some(1));
}

#[test]
fn pkid_consecutive_alloc_returns_incremental_ids() {
    let s = session(4);
    let ids: Vec<u16> = (0..4).filter_map(|_| s.alloc_pkid()).collect();
    assert_eq!(ids, vec![1, 2, 3, 4]);
}

#[test]
fn pkid_alloc_returns_none_when_all_ids_exhausted() {
    let s = session(4);
    for _ in 0..4 {
        s.alloc_pkid();
    }
    assert_eq!(s.alloc_pkid(), None);
}

#[test]
fn pkid_alloc_scans_past_occupied_slots_with_wraparound() {
    let s = session(4);
    for _ in 0..4 {
        s.alloc_pkid();
    }
    s.release_pkid(2);
    let pkid = s.alloc_pkid();
    assert_eq!(pkid, Some(2));
}

#[test]
fn pkid_release_untracked_does_not_panic() {
    let s = session(4);
    s.release_pkid(3);
    // 依然可以正常分配
    assert_eq!(s.alloc_pkid(), Some(1));
}

#[test]
fn pkid_alloc_succeeds_after_clean_session_reset() {
    let s = session(4);
    for _ in 0..4 {
        s.alloc_pkid();
    }
    assert_eq!(s.alloc_pkid(), None);
    s.on_connect(false);
    assert_eq!(s.alloc_pkid(), Some(1));
}

#[test]
fn qos1_puback_completes_flow_and_notifies_token() {
    let s = session(4);
    let pkid = s.alloc_pkid().unwrap();
    let rx = track_qos1(&s, pkid);

    assert_eq!(s.on_puback(pkid), Ok(()));

    match rx.try_recv() {
        Ok(AckResult::Success) => {}
        other => panic!("expected Success, got {other:?}"),
    }

    // slot released — can allocate again
    assert!(s.alloc_pkid().is_some());
}

#[test]
fn qos1_puback_for_untracked_pkid_returns_unknown_error() {
    let s = session(4);
    assert_eq!(s.on_puback(99), Err(SessionError::UnknownPkid(99)));
}

#[test]
fn qos1_puback_on_qos2_slot_returns_wrong_stage_error() {
    let s = session(4);
    let pkid = s.alloc_pkid().unwrap();
    let _rx = track_qos2(&s, pkid);

    assert_eq!(s.on_puback(pkid), Err(SessionError::WrongStage(pkid)));
}

#[test]
fn qos1_puback_out_of_order_each_token_resolves_independently() {
    let s = session(4);
    let p1 = s.alloc_pkid().unwrap();
    let p2 = s.alloc_pkid().unwrap();
    let p3 = s.alloc_pkid().unwrap();
    let rx1 = track_qos1(&s, p1);
    let rx2 = track_qos1(&s, p2);
    let rx3 = track_qos1(&s, p3);

    // out-of-order acks
    assert_eq!(s.on_puback(p2), Ok(()));
    assert_eq!(s.on_puback(p3), Ok(()));
    assert_eq!(s.on_puback(p1), Ok(()));

    assert!(matches!(rx1.try_recv(), Ok(AckResult::Success)));
    assert!(matches!(rx2.try_recv(), Ok(AckResult::Success)));
    assert!(matches!(rx3.try_recv(), Ok(AckResult::Success)));
}

#[test]
fn qos2_pubrec_then_pubcomp_completes_flow() {
    let s = session(4);
    let pkid = s.alloc_pkid().unwrap();
    let rx = track_qos2(&s, pkid);

    assert_eq!(s.on_pubrec(pkid), Ok(()));
    assert_eq!(s.on_pubcomp(pkid), Ok(()));

    match rx.try_recv() {
        Ok(AckResult::Success) => {}
        other => panic!("expected Success, got {other:?}"),
    }
}

#[test]
fn qos2_pubrec_for_untracked_pkid_returns_unknown_error() {
    let s = session(4);
    assert_eq!(s.on_pubrec(99), Err(SessionError::UnknownPkid(99)));
}

#[test]
fn qos2_pubrec_on_qos1_slot_returns_wrong_stage_error() {
    let s = session(4);
    let pkid = s.alloc_pkid().unwrap();
    let _rx = track_qos1(&s, pkid);

    assert_eq!(s.on_pubrec(pkid), Err(SessionError::WrongStage(pkid)));
}

#[test]
fn qos2_pubcomp_before_pubrec_returns_wrong_stage_error() {
    let s = session(4);
    let pkid = s.alloc_pkid().unwrap();
    let _rx = track_qos2(&s, pkid);

    // skip PUBREC, jump directly to PUBCOMP
    assert_eq!(s.on_pubcomp(pkid), Err(SessionError::WrongStage(pkid)));
}

#[test]
fn qos2_pubcomp_for_untracked_pkid_returns_unknown_error() {
    let s = session(4);
    assert_eq!(s.on_pubcomp(99), Err(SessionError::UnknownPkid(99)));
}

#[test]
fn suback_delivers_granted_qos_codes_to_token() {
    let s = session(4);
    let pkid = s.alloc_pkid().unwrap();
    let rx = s.track_sub(pkid);

    let codes = vec![
        SubscribeReturnCode::Success(QoS::AtLeastOnce),
        SubscribeReturnCode::Success(QoS::AtMostOnce),
    ];
    s.on_suback(pkid, codes.clone());

    match rx.try_recv() {
        Ok(AckResult::SubAck(got)) => assert_eq!(got, codes),
        other => panic!("expected SubAck, got {other:?}"),
    }
}

#[test]
fn unsuback_delivers_success_to_token() {
    let s = session(4);
    let pkid = s.alloc_pkid().unwrap();
    let rx = s.track_sub(pkid);

    s.on_unsuback(pkid);

    match rx.try_recv() {
        Ok(AckResult::Success) => {}
        other => panic!("expected Success, got {other:?}"),
    }
}

#[test]
fn suback_for_untracked_pkid_is_silent_noop() {
    let s = session(4);
    s.on_suback(99, vec![SubscribeReturnCode::Success(QoS::AtLeastOnce)]);
}

#[test]
fn unsuback_for_untracked_pkid_is_silent_noop() {
    let s = session(4);
    s.on_unsuback(99);
}

#[test]
fn incoming_track_first_time_returns_not_duplicate() {
    let s = session(4);
    assert!(!s.track_incoming(10));
}

#[test]
fn incoming_track_same_pkid_twice_returns_duplicate() {
    let s = session(4);
    assert!(!s.track_incoming(10));
    assert!(s.track_incoming(10));
}

#[test]
fn incoming_release_removes_tracked_pkid() {
    let s = session(4);
    s.track_incoming(10);
    assert_eq!(s.release_incoming(10), Ok(()));
}

#[test]
fn incoming_release_untracked_returns_unknown_error() {
    let s = session(4);
    assert_eq!(s.release_incoming(99), Err(SessionError::UnknownPkid(99)));
}

#[test]
fn incoming_track_after_release_is_treated_as_new_message() {
    let s = session(4);
    s.track_incoming(10);
    s.release_incoming(10).unwrap();
    assert!(!s.track_incoming(10));
}

#[test]
fn lifecycle_on_connect_session_present_returns_qos1_retransmit_with_dup() {
    let s = session(4);
    let pkid = s.alloc_pkid().unwrap();
    let publish = Publish {
        dup: false,
        qos: QoS::AtLeastOnce,
        retain: false,
        topic: "t/1".to_string(),
        pkid: Some(pkid),
        payload: Bytes::from("p"),
    };
    let _rx = s.track_publish(pkid, publish);

    let retransmits = s.on_connect(true);
    assert_eq!(retransmits.len(), 1);
    match &retransmits[0] {
        Retransmit::Publish(p) => {
            assert!(p.dup, "retransmit must have dup=true");
            assert_eq!(p.pkid, Some(pkid));
            assert_eq!(p.topic, "t/1");
        }
        other => panic!("expected Retransmit::Publish, got {other:?}"),
    }
}

#[test]
fn lifecycle_on_connect_session_present_returns_pubrel_for_mid_qos2() {
    let s = session(4);
    let pkid = s.alloc_pkid().unwrap();
    let publish = Publish {
        dup: false,
        qos: QoS::ExactlyOnce,
        retain: false,
        topic: "t/2".to_string(),
        pkid: Some(pkid),
        payload: Bytes::from("p"),
    };
    let _rx = s.track_publish(pkid, publish);

    // advance to WaitingPubComp stage
    s.on_pubrec(pkid).unwrap();

    let retransmits = s.on_connect(true);
    assert_eq!(retransmits.len(), 1);
    assert_eq!(retransmits[0], Retransmit::PubRel { pkid });
}

#[test]
fn lifecycle_on_connect_clean_session_clears_all_state() {
    let s = session(4);
    let pkid = s.alloc_pkid().unwrap();
    let publish = Publish {
        dup: false,
        qos: QoS::AtLeastOnce,
        retain: false,
        topic: "t".to_string(),
        pkid: Some(pkid),
        payload: Bytes::from("p"),
    };
    let _rx = s.track_publish(pkid, publish);
    s.track_incoming(10);

    let retransmits = s.on_connect(false);
    assert!(retransmits.is_empty());

    // outgoing slots cleared
    assert_eq!(s.alloc_pkid(), Some(1));
    // incoming set cleared
    assert!(!s.track_incoming(10));
}

#[test]
fn lifecycle_on_disconnect_wakes_all_pending_tokens_with_error() {
    let s = session(4);
    let mut rxs = Vec::new();
    for _ in 0..3 {
        let pkid = s.alloc_pkid().unwrap();
        let publish = Publish {
            dup: false,
            qos: QoS::AtLeastOnce,
            retain: false,
            topic: "t".to_string(),
            pkid: Some(pkid),
            payload: Bytes::from("p"),
        };
        let rx = s.track_publish(pkid, publish);
        rxs.push(rx);
    }

    s.on_disconnect();

    for (i, rx) in rxs.into_iter().enumerate() {
        match rx.try_recv() {
            Ok(AckResult::Error(_)) => {}
            other => panic!("token {i}: expected Error(Disconnected), got {other:?}"),
        }
    }
}

#[test]
fn lifecycle_on_disconnect_frees_all_pkid_slots() {
    let s = session(4);
    for _ in 0..4 {
        let pkid = s.alloc_pkid().unwrap();
        let publish = Publish {
            dup: false,
            qos: QoS::AtLeastOnce,
            retain: false,
            topic: "t".to_string(),
            pkid: Some(pkid),
            payload: Bytes::from("p"),
        };
        s.track_publish(pkid, publish);
    }
    assert_eq!(s.alloc_pkid(), None);

    s.on_disconnect();

    assert!(s.alloc_pkid().is_some());
}
