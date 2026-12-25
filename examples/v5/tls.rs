//! MQTT 5.0 over TLS example with mTLS support.
//!
//! Demonstrates:
//! - Custom CA certificate loading from file
//! - Mutual TLS (client certificate + private key)
//! - Environment variable driven configuration
//!
//! # Environment Variables
//!
//! | Variable               | Description                          | Default         |
//! |------------------------|--------------------------------------|-----------------|
//! | `MQTT_ADDR`            | Broker address (host:port)           | 127.0.0.1:8883  |
//! | `MQTT_TLS_SERVER_NAME` | SNI server name                      | localhost       |
//! | `MQTT_TLS_CA`          | Path to CA certificate (PEM)         | (system roots)  |
//! | `MQTT_TLS_CERT`        | Path to client certificate (PEM)     | (none)          |
//! | `MQTT_TLS_KEY`         | Path to client private key (PEM)     | (none)          |
//! | `MQTT_TLS_SKIP_VERIFY` | Set to skip server cert verification | (disabled)      |
//! | `MQTT_USER`            | Username for CONNECT                 | (none)          |
//! | `MQTT_PASS`            | Password for CONNECT                 | (none)          |
//!
//! # Usage
//!
//! ```bash
//! # Basic TLS (system CA roots)
//! MQTT_ADDR=broker.example.com:8883 \
//!   MQTT_TLS_SERVER_NAME=broker.example.com \
//!   cargo run -p symqtt-examples --example v5-tls
//!
//! # Custom CA
//! MQTT_TLS_CA=./certs/ca.pem cargo run -p symqtt-examples --example v5-tls
//!
//! # mTLS (mutual authentication)
//! MQTT_TLS_CA=./certs/ca.pem \
//!   MQTT_TLS_CERT=./certs/client.pem \
//!   MQTT_TLS_KEY=./certs/client-key.pem \
//!   cargo run -p symqtt-examples --example v5-tls
//! ```

use std::time::Duration;

use symqtt::v5::{Client, ConnectOptions, Disconnect, Error, InboundHandler, Publish, ReasonCode, Session};
use symqtt_transport::tls::{CertificateDer, ClientAuth, PemObject, PrivateKeyDer, TlsConfig, TlsTransport};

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

fn main() {
    env_logger::init();

    let addr = std::env::var("MQTT_ADDR").unwrap_or_else(|_| "127.0.0.1:8883".to_string());
    let server_name = std::env::var("MQTT_TLS_SERVER_NAME").unwrap_or_else(|_| "localhost".to_string());

    // Custom CA certificate (overrides system root store)
    let ca = std::env::var("MQTT_TLS_CA").ok().map(|path| {
        CertificateDer::pem_file_iter(path)
            .and_then(Iterator::collect)
            .expect("failed to load CA certificates")
    });

    // Client certificate + key for mutual TLS
    let client_auth = match (std::env::var("MQTT_TLS_CERT"), std::env::var("MQTT_TLS_KEY")) {
        (Ok(cert_path), Ok(key_path)) => {
            log::info!("mTLS enabled: cert={cert_path}, key={key_path}");
            Some(ClientAuth {
                cert_chain: CertificateDer::pem_file_iter(&cert_path)
                    .and_then(Iterator::collect)
                    .expect("failed to load client certificate chain"),
                key: PrivateKeyDer::from_pem_file(&key_path).expect("failed to load client private key"),
            })
        }
        (Ok(_), Err(_)) | (Err(_), Ok(_)) => {
            panic!("MQTT_TLS_CERT and MQTT_TLS_KEY must both be set for mTLS");
        }
        _ => None,
    };

    let tls_config = TlsConfig {
        server_name,
        ca,
        client_auth,
        danger_skip_verify: std::env::var("MQTT_TLS_SKIP_VERIFY").is_ok(),
    };

    let opts = ConnectOptions {
        client_id: "symqtt-v5-tls-example".to_string(),
        keep_alive: Duration::from_secs(30),
        username: std::env::var("MQTT_USER").ok(),
        password: std::env::var("MQTT_PASS").ok().map(bytes::Bytes::from),
        ..Default::default()
    };

    let session = Session::new();
    let transport = TlsTransport::builder(&addr, tls_config)
        .connect_timeout(Duration::from_secs(5))
        .nodelay(true)
        .connect()
        .expect("tls connect failed");
    let client = Client::connect(opts, Handler, session, transport).expect("mqtt connect failed");

    log::info!("connected via TLS to {addr}");

    client.disconnect(ReasonCode::Success, Some(Duration::from_secs(5)));
    log::info!("disconnected");
}
