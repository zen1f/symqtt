//! MQTT 3.1.1 unsubscribe example.

use std::thread;
use std::time::Duration;

use bytes::Bytes;
use symqtt::v3::{Client, ConnectOptions, Error, InboundHandler, Publish, PublishMessage, QoS, Session};
use symqtt_transport::tcp::TcpTransport;

struct Handler;

impl InboundHandler for Handler {
    fn on_publish(&self, msg: &Publish) {
        log::info!("received: topic={:?} payload={:?}", msg.topic, msg.payload);
    }

    fn on_disconnect(&self, err: &Error) {
        log::warn!("disconnected: {err}");
    }
}

fn main() {
    env_logger::init();

    let addr = std::env::var("MQTT_ADDR").unwrap_or_else(|_| "127.0.0.1:1883".to_string());

    let opts = ConnectOptions {
        client_id: "symqtt-v3-unsub-example".to_string(),
        clean_session: true,
        keep_alive: Duration::from_secs(30),
        will: None,
        username: std::env::var("MQTT_USER").ok(),
        password: std::env::var("MQTT_PASS").ok().map(bytes::Bytes::from),
        connect_timeout: Some(Duration::from_secs(5)),
        ping_timeout: None,
    };

    let session = Session::new();
    let transport = TcpTransport::builder(&addr).connect().expect("tcp connect failed");
    let client = Client::connect(opts, Handler, session, transport).expect("mqtt connect failed");

    // Subscribe
    let token = client
        .subscribe(&[("example/v3/unsub", QoS::AtLeastOnce)], None)
        .expect("subscribe failed");
    token
        .wait_timeout(Duration::from_secs(5))
        .expect("subscribe ack failed");
    log::info!("subscribed to example/v3/unsub");

    // Publish a message (should be received)
    let msg = PublishMessage::new("example/v3/unsub", Bytes::from("before unsub")).qos(QoS::AtLeastOnce);
    if let Some(tok) = client.publish(&msg).expect("publish failed") {
        tok.wait_timeout(Duration::from_secs(5)).expect("publish ack failed");
    }
    thread::sleep(Duration::from_millis(500));

    // Unsubscribe
    let token = client
        .unsubscribe(&["example/v3/unsub"], None)
        .expect("unsubscribe failed");
    token
        .wait_timeout(Duration::from_secs(5))
        .expect("unsubscribe ack failed");
    log::info!("unsubscribed from example/v3/unsub");

    // Publish again (should NOT be received)
    let msg = PublishMessage::new("example/v3/unsub", Bytes::from("after unsub")).qos(QoS::AtLeastOnce);
    if let Some(tok) = client.publish(&msg).expect("publish failed") {
        tok.wait_timeout(Duration::from_secs(5)).expect("publish ack failed");
    }
    client.disconnect(Some(Duration::from_secs(5)));
    log::info!("done");
}
