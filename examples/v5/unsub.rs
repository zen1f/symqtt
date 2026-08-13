//! MQTT 5.0 unsubscribe example.

use std::thread;
use std::time::Duration;

use bytes::Bytes;
use symqtt::v5::{
    Client, ConnectOptions, Disconnect, Error, InboundHandler, Publish, PublishMessage, QoS, ReasonCode, Session,
    SubscribeFilter,
};
use symqtt_transport::tcp::TcpTransport;

struct Handler;

impl InboundHandler for Handler {
    fn on_publish(&self, msg: &Publish) {
        log::info!("received: topic={:?} payload={:?}", msg.topic, msg.payload);
    }

    fn on_disconnect(&self, err: &Error) {
        log::warn!("disconnected: {err}");
    }

    fn on_server_disconnect(&self, dc: &Disconnect) {
        log::warn!("server disconnect: {:?}", dc.reason_code);
    }
}

fn main() {
    env_logger::init();

    let addr = std::env::var("MQTT_ADDR").unwrap_or_else(|_| "127.0.0.1:1883".to_string());

    let opts = ConnectOptions {
        client_id: "symqtt-v5-unsub-example".to_string(),
        keep_alive: Duration::from_secs(30),
        username: std::env::var("MQTT_USER").ok(),
        password: std::env::var("MQTT_PASS").ok().map(bytes::Bytes::from),
        ..Default::default()
    };

    let session = Session::new();
    let transport = TcpTransport::builder(&addr).connect().expect("tcp connect failed");
    let client = Client::connect(opts, Handler, session, transport).expect("mqtt connect failed");

    // Subscribe
    let token = client
        .subscribe(
            &[SubscribeFilter::new("example/v5/unsub", QoS::AtLeastOnce)],
            None,
            None,
        )
        .expect("subscribe failed");
    let codes = token
        .wait_timeout(Duration::from_secs(5))
        .expect("subscribe ack failed");
    assert!(codes.iter().all(|c| c.is_success()), "subscribe rejected: {codes:?}");
    log::info!("subscribed to example/v5/unsub");

    // Publish (should be received)
    let msg = PublishMessage::new("example/v5/unsub", Bytes::from("before unsub")).qos(QoS::AtLeastOnce);
    if let Some(tok) = client.publish(&msg).expect("publish failed") {
        let detail = tok.wait_timeout(Duration::from_secs(5)).expect("publish ack failed");
        assert!(
            detail.reason_code.is_success(),
            "publish rejected: {:?}",
            detail.reason_code
        );
    }
    thread::sleep(Duration::from_millis(500));

    // Unsubscribe
    let token = client
        .unsubscribe(&["example/v5/unsub"], None, None)
        .expect("unsubscribe failed");
    let codes = token
        .wait_timeout(Duration::from_secs(5))
        .expect("unsubscribe ack failed");
    assert!(codes.iter().all(|c| c.is_success()), "unsubscribe rejected: {codes:?}");
    log::info!("unsubscribed from example/v5/unsub");

    // Publish again (should NOT be received)
    let msg = PublishMessage::new("example/v5/unsub", Bytes::from("after unsub")).qos(QoS::AtLeastOnce);
    if let Some(tok) = client.publish(&msg).expect("publish failed") {
        let detail = tok.wait_timeout(Duration::from_secs(5)).expect("publish ack failed");
        assert!(
            detail.reason_code.is_success(),
            "publish rejected: {:?}",
            detail.reason_code
        );
    }

    thread::sleep(Duration::from_secs(1));
    client.disconnect(ReasonCode::Success, Some(Duration::from_secs(5)));
    log::info!("done");
}
