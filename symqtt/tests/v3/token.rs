//! Unit tests for Token wait semantics

use std::sync::mpsc;
use std::time::Duration;

use symqtt::v3::{AckResult, Error, QoS, SubscribeReturnCode, Token};

#[test]
fn unit_token_wait_returns_ok_on_success() {
    let (tx, rx) = mpsc::sync_channel(1);
    tx.send(AckResult::Success).unwrap();
    let token: Token<()> = Token::new(rx);
    assert!(token.wait().is_ok());
}

#[test]
fn unit_token_wait_returns_error_on_ack_error() {
    let (tx, rx) = mpsc::sync_channel(1);
    tx.send(AckResult::Error(Error::Disconnected)).unwrap();
    let token: Token<()> = Token::new(rx);
    assert!(matches!(token.wait(), Err(Error::Disconnected)));
}

#[test]
fn unit_token_wait_returns_disconnected_when_channel_closed() {
    let (tx, rx) = mpsc::sync_channel::<AckResult>(1);
    drop(tx);
    let token: Token<()> = Token::new(rx);
    assert!(matches!(token.wait(), Err(Error::Disconnected)));
}

#[test]
fn unit_token_wait_treats_suback_as_success() {
    let (tx, rx) = mpsc::sync_channel(1);
    let codes = vec![SubscribeReturnCode::Success(QoS::AtLeastOnce)];
    tx.send(AckResult::SubAck(codes)).unwrap();
    let token: Token<()> = Token::new(rx);
    assert!(token.wait().is_ok());
}

#[test]
fn unit_token_wait_timeout_returns_ok_on_success() {
    let (tx, rx) = mpsc::sync_channel(1);
    tx.send(AckResult::Success).unwrap();
    let token: Token<()> = Token::new(rx);
    assert!(token.wait_timeout(Duration::from_secs(1)).is_ok());
}

#[test]
fn unit_token_wait_timeout_returns_error_on_disconnect() {
    let (tx, rx) = mpsc::sync_channel(1);
    tx.send(AckResult::Error(Error::Disconnected)).unwrap();
    let token: Token<()> = Token::new(rx);
    let result = token.wait_timeout(Duration::from_secs(1));
    assert!(matches!(result, Err(Error::Disconnected)));
}

#[test]
fn unit_token_wait_timeout_returns_timeout_when_no_ack() {
    let (_tx, rx) = mpsc::sync_channel::<AckResult>(1);
    let token: Token<()> = Token::new(rx);
    let result = token.wait_timeout(Duration::from_millis(10));
    assert!(matches!(result, Err(Error::Timeout)));
}

#[test]
fn unit_token_wait_timeout_treats_suback_as_success() {
    let (tx, rx) = mpsc::sync_channel(1);
    let codes = vec![SubscribeReturnCode::Success(QoS::AtLeastOnce)];
    tx.send(AckResult::SubAck(codes)).unwrap();
    let token: Token<()> = Token::new(rx);
    assert!(token.wait_timeout(Duration::from_secs(1)).is_ok());
}

#[test]
fn unit_token_try_recv_returns_none_when_pending() {
    let (_tx, rx) = mpsc::sync_channel::<AckResult>(1);
    let token: Token<()> = Token::new(rx);
    assert!(token.try_recv().is_none());
}

#[test]
fn unit_token_try_recv_returns_result_after_ack() {
    let (tx, rx) = mpsc::sync_channel(1);
    tx.send(AckResult::Success).unwrap();
    let token: Token<()> = Token::new(rx);
    assert!(matches!(token.try_recv(), Some(Ok(()))));
}

#[test]
fn suback_token_wait_returns_granted_qos_codes() {
    let (tx, rx) = mpsc::sync_channel(1);
    let codes = vec![
        SubscribeReturnCode::Success(QoS::AtLeastOnce),
        SubscribeReturnCode::Success(QoS::ExactlyOnce),
    ];
    tx.send(AckResult::SubAck(codes.clone())).unwrap();
    let token: Token<Vec<SubscribeReturnCode>> = Token::new(rx);
    assert_eq!(token.wait().unwrap(), codes);
}

#[test]
fn suback_token_wait_returns_disconnected_when_channel_closed() {
    let (tx, rx) = mpsc::sync_channel::<AckResult>(1);
    drop(tx);
    let token: Token<Vec<SubscribeReturnCode>> = Token::new(rx);
    assert!(matches!(token.wait(), Err(Error::Disconnected)));
}

#[test]
fn suback_token_wait_timeout_returns_granted_qos_codes() {
    let (tx, rx) = mpsc::sync_channel(1);
    let codes = vec![
        SubscribeReturnCode::Success(QoS::AtLeastOnce),
        SubscribeReturnCode::Success(QoS::ExactlyOnce),
    ];
    tx.send(AckResult::SubAck(codes.clone())).unwrap();
    let token: Token<Vec<SubscribeReturnCode>> = Token::new(rx);
    assert_eq!(token.wait_timeout(Duration::from_secs(1)).unwrap(), codes);
}

#[test]
fn suback_token_wait_timeout_returns_timeout_when_no_suback() {
    let (_tx, rx) = mpsc::sync_channel::<AckResult>(1);
    let token: Token<Vec<SubscribeReturnCode>> = Token::new(rx);
    let result = token.wait_timeout(Duration::from_millis(10));
    assert!(matches!(result, Err(Error::Timeout)));
}

#[test]
fn suback_token_wait_timeout_returns_error_on_disconnect() {
    let (tx, rx) = mpsc::sync_channel(1);
    tx.send(AckResult::Error(Error::Disconnected)).unwrap();
    let token: Token<Vec<SubscribeReturnCode>> = Token::new(rx);
    let result = token.wait_timeout(Duration::from_secs(1));
    assert!(matches!(result, Err(Error::Disconnected)));
}

#[test]
fn suback_token_wait_timeout_returns_empty_vec_on_plain_success() {
    let (tx, rx) = mpsc::sync_channel(1);
    tx.send(AckResult::Success).unwrap();
    let token: Token<Vec<SubscribeReturnCode>> = Token::new(rx);
    assert_eq!(
        token.wait_timeout(Duration::from_secs(1)).unwrap(),
        Vec::<SubscribeReturnCode>::new()
    );
}

#[test]
fn suback_token_try_recv_returns_none_when_pending() {
    let (_tx, rx) = mpsc::sync_channel::<AckResult>(1);
    let token: Token<Vec<SubscribeReturnCode>> = Token::new(rx);
    assert!(token.try_recv().is_none());
}

#[test]
fn suback_token_try_recv_returns_codes_after_suback() {
    let (tx, rx) = mpsc::sync_channel(1);
    let codes = vec![
        SubscribeReturnCode::Success(QoS::AtMostOnce),
        SubscribeReturnCode::Success(QoS::ExactlyOnce),
    ];
    tx.send(AckResult::SubAck(codes.clone())).unwrap();
    let token: Token<Vec<SubscribeReturnCode>> = Token::new(rx);
    assert_eq!(token.try_recv().unwrap().unwrap(), codes);
}
