use std::time::Duration;

use symqtt::v3::{Client, QoS, Session};
use symqtt_codec::v3 as codec;

use super::common::{MockHandler, connack_accepted, decode_all_packets, mock_transport, test_connect_opts};

#[test]
fn subscribe_sends_packet_with_topic_filters() {
    let (transport, capture) = mock_transport(connack_accepted());
    let handler = MockHandler::new();
    let session = Session::new();

    let client = Client::connect(test_connect_opts(), handler, session, transport).unwrap();
    let _token = client.subscribe(&[("a/b", QoS::AtLeastOnce)], None).unwrap();
    client.disconnect(Some(Duration::from_secs(1)));

    let packets = decode_all_packets(&capture.lock().unwrap());
    let sub = packets.iter().find(|p| matches!(p, codec::Packet::Subscribe(_)));
    match sub {
        Some(codec::Packet::Subscribe(s)) => {
            assert_eq!(s.filters.len(), 1);
            assert_eq!(s.filters[0].topic, "a/b");
            assert_eq!(s.filters[0].qos, symqtt_codec::QoS::AtLeastOnce);
            assert!(s.pkid > 0);
        }
        _ => panic!("expected SUBSCRIBE in captured packets: {packets:?}"),
    }
}

#[test]
fn subscribe_multiple_filters_in_single_packet() {
    let (transport, capture) = mock_transport(connack_accepted());
    let handler = MockHandler::new();
    let session = Session::new();

    let client = Client::connect(test_connect_opts(), handler, session, transport).unwrap();
    let _token = client
        .subscribe(&[("a/+", QoS::AtMostOnce), ("b/#", QoS::ExactlyOnce)], None)
        .unwrap();
    client.disconnect(Some(Duration::from_secs(1)));

    let packets = decode_all_packets(&capture.lock().unwrap());
    let sub = packets.iter().find(|p| matches!(p, codec::Packet::Subscribe(_)));
    match sub {
        Some(codec::Packet::Subscribe(s)) => {
            assert_eq!(s.filters.len(), 2);
            assert_eq!(s.filters[0].topic, "a/+");
            assert_eq!(s.filters[0].qos, symqtt_codec::QoS::AtMostOnce);
            assert_eq!(s.filters[1].topic, "b/#");
            assert_eq!(s.filters[1].qos, symqtt_codec::QoS::ExactlyOnce);
        }
        _ => panic!("expected SUBSCRIBE in captured packets"),
    }
}

#[test]
fn subscribe_returns_window_full_when_exhausted() {
    let session = Session::with_max_inflight(2);
    let (transport, _capture) = mock_transport(connack_accepted());
    let handler = MockHandler::new();

    let client = Client::connect(test_connect_opts(), handler, session, transport).unwrap();

    client.subscribe(&[("a", QoS::AtMostOnce)], None).unwrap();
    client.subscribe(&[("b", QoS::AtMostOnce)], None).unwrap();

    let result = client.subscribe(&[("c", QoS::AtMostOnce)], None);
    match result {
        Err(symqtt::v3::Error::WindowFull) => {}
        Err(e) => panic!("expected WindowFull, got: {e:?}"),
        Ok(_) => panic!("expected WindowFull, got: Ok"),
    }

    client.disconnect(Some(Duration::from_secs(1)));
}

#[test]
fn unsubscribe_sends_packet_with_topics() {
    let (transport, capture) = mock_transport(connack_accepted());
    let handler = MockHandler::new();
    let session = Session::new();

    let client = Client::connect(test_connect_opts(), handler, session, transport).unwrap();
    let _token = client.unsubscribe(&["a/b"], None).unwrap();
    client.disconnect(Some(Duration::from_secs(1)));

    let packets = decode_all_packets(&capture.lock().unwrap());
    let unsub = packets.iter().find(|p| matches!(p, codec::Packet::Unsubscribe(_)));
    match unsub {
        Some(codec::Packet::Unsubscribe(u)) => {
            assert_eq!(u.topics, vec!["a/b"]);
            assert!(u.pkid > 0);
        }
        _ => panic!("expected UNSUBSCRIBE in captured packets: {packets:?}"),
    }
}

#[test]
fn unsubscribe_returns_window_full_when_exhausted() {
    let session = Session::with_max_inflight(2);
    let (transport, _capture) = mock_transport(connack_accepted());
    let handler = MockHandler::new();

    let client = Client::connect(test_connect_opts(), handler, session, transport).unwrap();

    client.unsubscribe(&["a"], None).unwrap();
    client.unsubscribe(&["b"], None).unwrap();

    let result = client.unsubscribe(&["c"], None);
    match result {
        Err(symqtt::v3::Error::WindowFull) => {}
        Err(e) => panic!("expected WindowFull, got: {e:?}"),
        Ok(_) => panic!("expected WindowFull, got: Ok"),
    }

    client.disconnect(Some(Duration::from_secs(1)));
}
