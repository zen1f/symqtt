//! MQTT 5.0 enhanced authentication example.
//!
//! Demonstrates `Client::connect_with_auth` with a custom `AuthHandler`.
//! The example uses a trivial challenge-response: the server sends a challenge
//! and the client responds with a fixed token. Real implementations would use
//! SCRAM, Kerberos, or similar mechanisms.

use std::time::Duration;

use bytes::Bytes;
use symqtt::v5::{
    AuthHandler, Client, ConnectOptions, Disconnect, Error, InboundHandler, Publish, ReasonCode, Session,
};
use symqtt_transport::tcp::TcpTransport;

struct Handler;

impl InboundHandler for Handler {
    fn on_publish(&self, msg: &Publish) {
        log::info!("received on {:?}: {:?}", msg.topic, msg.payload);
    }

    fn on_disconnect(&self, err: &Error) {
        log::warn!("disconnected: {err}");
    }

    fn on_server_disconnect(&self, dc: &Disconnect) {
        log::warn!("server disconnect: {:?}", dc.reason_code);
    }
}

struct MyAuthHandler;

impl AuthHandler for MyAuthHandler {
    fn on_auth_continue(&self, server_data: Option<&Bytes>) -> Option<Bytes> {
        log::info!("auth challenge received: {server_data:?}");
        // Respond with a fixed token (replace with real auth logic)
        Some(Bytes::from_static(b"my-auth-response"))
    }

    fn on_authenticated(&self) {
        log::info!("enhanced authentication succeeded");
    }
}

fn main() {
    env_logger::init();

    let addr = std::env::var("MQTT_ADDR").unwrap_or_else(|_| "127.0.0.1:1883".to_string());

    let opts = ConnectOptions {
        client_id: "symqtt-v5-auth-example".to_string(),
        keep_alive: Duration::from_secs(30),
        username: std::env::var("MQTT_USER").ok(),
        password: std::env::var("MQTT_PASS").ok().map(bytes::Bytes::from),
        auth_method: Some("EXAMPLE-AUTH".to_string()),
        auth_data: Some(Bytes::from_static(b"initial-client-data")),
        ..Default::default()
    };

    let session = Session::new();
    let transport = TcpTransport::builder(&addr).connect().expect("tcp connect failed");
    let client =
        Client::connect_with_auth(opts, Handler, session, transport, MyAuthHandler).expect("mqtt connect failed");

    log::info!("connected with enhanced auth to {addr}");

    client.disconnect(ReasonCode::Success, Some(Duration::from_secs(5)));
    log::info!("disconnected");
}
