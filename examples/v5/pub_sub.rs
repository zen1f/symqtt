//! MQTT 5.0 publish and subscribe example.

use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::thread;
use std::time::Duration;

use bytes::Bytes;
use symqtt::v5::{
    Client, ConnectOptions, Disconnect, Error, InboundHandler, Publish, PublishMessage, QoS, ReasonCode, Session,
    SubscribeFilter,
};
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

    fn on_server_disconnect(&self, dc: &Disconnect) {
        log::warn!("server disconnect: {:?}", dc.reason_code);
    }
}

fn main() {
    env_logger::init();

    let addr = std::env::var("MQTT_ADDR").unwrap_or_else(|_| "127.0.0.1:1883".to_string());

    let opts = ConnectOptions {
        client_id: "symqtt-v5-pubsub-example".to_string(),
        keep_alive: Duration::from_secs(30),
        username: std::env::var("MQTT_USER").ok(),
        password: std::env::var("MQTT_PASS").ok().map(bytes::Bytes::from),
        ..Default::default()
    };

    let count = Arc::new(AtomicU32::new(0));
    let handler = Handler { count: count.clone() };

    let session = Session::new();
    let transport = TcpTransport::builder(&addr).connect().expect("tcp connect failed");
    let client = Client::connect(opts, handler, session, transport).expect("mqtt connect failed");

    // Subscribe with subscription options
    let token = client
        .subscribe(&[SubscribeFilter::new("example/v5/#", QoS::AtLeastOnce)], None, None)
        .expect("subscribe failed");
    let codes = token
        .wait_timeout(Duration::from_secs(5))
        .expect("subscribe ack failed");
    assert!(codes.iter().all(|c| c.is_success()), "subscribe rejected: {codes:?}");
    log::info!("subscribed to example/v5/#");

    // Publish with v5 properties
    for i in 0..5 {
        let payload = format!("hello {i}");
        let msg = PublishMessage::new("example/v5/test", Bytes::from(payload))
            .qos(QoS::AtLeastOnce)
            .message_expiry_interval(Duration::from_secs(300));
        if let Some(tok) = client.publish(&msg).expect("publish failed") {
            let detail = tok.wait_timeout(Duration::from_secs(5)).expect("publish ack failed");
            assert!(
                detail.reason_code.is_success(),
                "publish rejected: {:?}",
                detail.reason_code
            );
        }
    }
    log::info!("published 5 messages");

    thread::sleep(Duration::from_secs(2));
    log::info!("received {} messages total", count.load(Ordering::Relaxed));

    client.disconnect(ReasonCode::Success, Some(Duration::from_secs(5)));
}
