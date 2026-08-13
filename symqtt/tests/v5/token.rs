//! Unit tests for v5 Token wait semantics

use std::sync::mpsc;

use symqtt::v5::{AckResult, Error, PublishAckDetail, ReasonCode, Token};
use symqtt_codec::v5::PubAckProperties;

#[test]
fn publish_token_wait_returns_ack_detail() {
    let (tx, rx) = mpsc::sync_channel(1);
    let props = PubAckProperties::default();
    tx.send(AckResult::Ack(ReasonCode::Success, props.clone())).unwrap();
    let token: Token<PublishAckDetail> = Token::new(rx);
    let detail = token.wait().unwrap();
    assert_eq!(detail.reason_code, ReasonCode::Success);
    assert_eq!(detail.properties, props);
}

#[test]
fn publish_token_wait_returns_success_on_plain_success() {
    let (tx, rx) = mpsc::sync_channel(1);
    tx.send(AckResult::Success).unwrap();
    let token: Token<PublishAckDetail> = Token::new(rx);
    let detail = token.wait().unwrap();
    assert_eq!(detail.reason_code, ReasonCode::Success);
}

#[test]
fn publish_token_wait_returns_error_on_ack_error() {
    let (tx, rx) = mpsc::sync_channel(1);
    tx.send(AckResult::Error(Error::Disconnected)).unwrap();
    let token: Token<PublishAckDetail> = Token::new(rx);
    assert!(matches!(token.wait(), Err(Error::Disconnected)));
}

#[test]
fn publish_token_wait_returns_disconnected_when_channel_closed() {
    let (tx, rx) = mpsc::sync_channel::<AckResult>(1);
    drop(tx);
    let token: Token<PublishAckDetail> = Token::new(rx);
    assert!(matches!(token.wait(), Err(Error::Disconnected)));
}

#[test]
fn suback_token_wait_returns_reason_codes() {
    let (tx, rx) = mpsc::sync_channel(1);
    let codes = vec![ReasonCode::Success, ReasonCode::GrantedQoS1];
    tx.send(AckResult::SubAck(codes.clone(), Default::default())).unwrap();
    let token: Token<Vec<ReasonCode>> = Token::new(rx);
    assert_eq!(token.wait().unwrap(), codes);
}

#[test]
fn unsuback_token_wait_returns_reason_codes() {
    let (tx, rx) = mpsc::sync_channel(1);
    let codes = vec![ReasonCode::Success];
    tx.send(AckResult::UnsubAck(codes.clone(), Default::default())).unwrap();
    let token: Token<Vec<ReasonCode>> = Token::new(rx);
    assert_eq!(token.wait().unwrap(), codes);
}

#[test]
fn suback_token_wait_returns_disconnected_when_channel_closed() {
    let (tx, rx) = mpsc::sync_channel::<AckResult>(1);
    drop(tx);
    let token: Token<Vec<ReasonCode>> = Token::new(rx);
    assert!(matches!(token.wait(), Err(Error::Disconnected)));
}
