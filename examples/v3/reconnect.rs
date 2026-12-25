//! MQTT 3.1.1 reconnect example.
//!
//! Demonstrates automatic reconnection triggered from `on_disconnect`:
//! - Session is shared across connections to retain inflight QoS 1/2 messages
//! - `clean_session: false` tells the broker to keep session state
//! - On reconnect, inflight messages are automatically retransmitted

use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use bytes::Bytes;
use symqtt::v3::{Client, ConnectOptions, Error, InboundHandler, Publish, PublishMessage, QoS, Session};
use symqtt_transport::tcp::TcpTransport;

type MqttClient = Client<Handler, TcpTransport>;

struct Shared {
    addr: String,
    session: Session,
    recv_count: AtomicU32,
    client: Mutex<Option<MqttClient>>,
}

struct Handler(Arc<Shared>);

impl Handler {
    fn reconnect(&self) {
        loop {
            let backoff = Duration::from_secs(2);
            log::info!("will reconnect in {backoff:?}...");
            thread::sleep(backoff);

            let transport = match TcpTransport::builder(&self.0.addr).connect() {
                Ok(t) => t,
                Err(e) => {
                    log::error!("tcp reconnect failed: {e}, retrying...");
                    continue;
                }
            };

            let handler = Handler(self.0.clone());
            let client = match Client::connect(make_opts(), handler, self.0.session.clone(), transport) {
                Ok(c) => c,
                Err(e) => {
                    log::error!("mqtt reconnect failed: {e}, retrying...");
                    continue;
                }
            };

            // Re-subscribe
            if let Err(e) = client
                .subscribe(&[("example/v3/reconnect/#", QoS::AtLeastOnce)], None)
                .and_then(|tok| tok.wait_timeout(Duration::from_secs(5)))
            {
                log::warn!("re-subscribe failed: {e}");
            }

            *self.0.client.lock().unwrap() = Some(client);
            log::info!("reconnected successfully");
            return;
        }
    }
}

impl InboundHandler for Handler {
    fn on_publish(&self, msg: &Publish) {
        let n = self.0.recv_count.fetch_add(1, Ordering::Relaxed) + 1;
        log::info!("[#{n}] topic={:?} payload={:?}", msg.topic, msg.payload);
    }

    fn on_disconnect(&self, err: &Error) {
        log::warn!("disconnected: {err}");
        *self.0.client.lock().unwrap() = None;
        self.reconnect();
    }
}

fn make_opts() -> ConnectOptions {
    ConnectOptions {
        client_id: "symqtt-v3-reconnect".to_string(),
        clean_session: false,
        keep_alive: Duration::from_secs(30),
        will: None,
        username: std::env::var("MQTT_USER").ok(),
        password: std::env::var("MQTT_PASS").ok().map(Bytes::from),
        connect_timeout: Some(Duration::from_secs(5)),
        ping_timeout: None,
    }
}

fn main() {
    env_logger::init();

    let addr = std::env::var("MQTT_ADDR").unwrap_or_else(|_| "127.0.0.1:1883".to_string());
    let session = Session::new();

    let shared = Arc::new(Shared {
        addr: addr.clone(),
        session: session.clone(),
        recv_count: AtomicU32::new(0),
        client: Mutex::new(None),
    });

    // Initial connect
    let handler = Handler(shared.clone());
    let transport = TcpTransport::builder(&addr).connect().expect("tcp connect failed");
    let client = Client::connect(make_opts(), handler, session, transport).expect("mqtt connect failed");

    client
        .subscribe(&[("example/v3/reconnect/#", QoS::AtLeastOnce)], None)
        .unwrap()
        .wait_timeout(Duration::from_secs(5))
        .expect("subscribe ack failed");
    log::info!("subscribed");

    *shared.client.lock().unwrap() = Some(client);

    // Main loop: publish periodically, connection is auto-recovered in on_disconnect
    for i in 0u32..=u32::MAX {
        thread::sleep(Duration::from_secs(3));

        let guard = shared.client.lock().unwrap();
        let Some(client) = guard.as_ref() else {
            log::info!("waiting for reconnect...");
            continue;
        };

        let msg =
            PublishMessage::new("example/v3/reconnect/test", Bytes::from(format!("msg-{i}"))).qos(QoS::AtLeastOnce);
        match client.publish(&msg) {
            Ok(Some(tok)) => {
                if let Err(e) = tok.wait_timeout(Duration::from_secs(5)) {
                    log::warn!("publish ack timeout: {e}");
                }
            }
            Ok(None) => {}
            Err(e) => log::warn!("publish failed: {e}"),
        }
    }
}
