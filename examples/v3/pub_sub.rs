//! MQTT 3.1.1 publish and subscribe example.

use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::thread;
use std::time::Duration;

use bytes::Bytes;
use symqtt::v3::{Client, ConnectOptions, Error, InboundHandler, Publish, PublishMessage, QoS, Session};
use symqtt_transport::tcp::TcpTransport;

struct Handler {
    count: Arc<AtomicU32>,
}

impl InboundHandler for Handler {
    fn on_publish(&self, msg: &Publish) {
        let n = self.count.fetch_add(1, Ordering::Relaxed) + 1;
        log::info!("[#{n}] topic={:?} payload={:?}", msg.topic, msg.payload);
    }

    fn on_disconnect(&self, err: &Error) {
        log::warn!("disconnected: {err}");
    }
}

fn main() {
    env_logger::init();

    let addr = std::env::var("MQTT_ADDR").unwrap_or_else(|_| "127.0.0.1:1883".to_string());

    let opts = ConnectOptions {
        client_id: "symqtt-v3-pubsub-example".to_string(),
        clean_session: false,
        keep_alive: Duration::from_secs(30),
        will: None,
        username: std::env::var("MQTT_USER").ok(),
        password: std::env::var("MQTT_PASS").ok().map(bytes::Bytes::from),
        connect_timeout: Some(Duration::from_secs(5)),
        ping_timeout: None,
    };

    let count = Arc::new(AtomicU32::new(0));
    let handler = Handler { count: count.clone() };

    let session = Session::new();
    let transport = TcpTransport::builder(&addr).connect().expect("tcp connect failed");
    let client = Client::connect(opts, handler, session, transport).expect("mqtt connect failed");

    // Subscribe
    let token = client
        .subscribe(&[("example/v3/#", QoS::AtLeastOnce)], None)
        .expect("subscribe failed");
    token
        .wait_timeout(Duration::from_secs(5))
        .expect("subscribe ack failed");
    log::info!("subscribed to example/v3/#");

    // Publish
    for i in 0..5 {
        let payload = format!("hello {i}");
        let msg = PublishMessage::new("example/v3/test", Bytes::from(payload)).qos(QoS::AtLeastOnce);
        if let Some(tok) = client.publish(&msg).expect("publish failed") {
            tok.wait_timeout(Duration::from_secs(5)).expect("publish ack failed");
        }
    }
    log::info!("published 5 messages");

    thread::sleep(Duration::from_secs(2));
    log::info!("received {} messages total", count.load(Ordering::Relaxed));

    client.disconnect(Some(Duration::from_secs(5)));
}
