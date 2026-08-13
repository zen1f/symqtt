//! SUBSCRIBE, SUBACK, UNSUBSCRIBE, and UNSUBACK packet encoding/decoding
//! [MQTT-3.8 – MQTT-3.11]
//!
//! ```text
//! SUBSCRIBE packet format [MQTT-3.8]:
//!
//!   Fixed Header:
//!     Byte 1: 0x82 (type=8, flags=0b0010)
//!     Byte 2..N: Remaining Length (variable-length integer)
//!
//!   Variable Header:
//!     Packet Identifier: 2 bytes (big-endian)
//!
//!   Payload (one or more topic filter / QoS pairs):
//!     Topic Filter:  UTF-8 string (2-byte length + content)
//!     Requested QoS: 1 byte (bits 1-0 = QoS, bits 7-2 reserved = 0)
//!     ... (repeated for each subscription)
//!
//! SUBACK packet format [MQTT-3.9]:
//!
//!   Fixed Header:
//!     Byte 1: 0x90 (type=9, flags=0b0000)
//!     Byte 2..N: Remaining Length (variable-length integer)
//!
//!   Variable Header:
//!     Packet Identifier: 2 bytes (big-endian)
//!
//!   Payload:
//!     Return Code: 1 byte per filter (0x00, 0x01, 0x02, or 0x80)
//!     ... (one per subscription in the corresponding SUBSCRIBE)
//!
//! UNSUBSCRIBE packet format [MQTT-3.10]:
//!
//!   Fixed Header:
//!     Byte 1: 0xA2 (type=10, flags=0b0010)
//!     Byte 2..N: Remaining Length (variable-length integer)
//!
//!   Variable Header:
//!     Packet Identifier: 2 bytes (big-endian)
//!
//!   Payload (one or more topic filters):
//!     Topic Filter: UTF-8 string (2-byte length + content)
//!     ... (repeated for each unsubscription)
//!
//! UNSUBACK packet format [MQTT-3.11]:
//!
//!   Fixed Header:
//!     Byte 1: 0xB0 (type=11, flags=0b0000)
//!     Byte 2: 0x02 (remaining length, always 2)
//!
//!   Variable Header:
//!     Packet Identifier: 2 bytes (big-endian)
//! ```

use bytes::{Buf, Bytes, BytesMut};

use crate::primitives::PACKET_ID_LEN;
use crate::{DecodeError, EncodeError, PacketType, QoS, primitives};

/// Wire value marking a rejected subscription in SUBACK [MQTT-3.9.3]
const SUBACK_FAILURE: u8 = 0x80;

/// Filters a client typically subscribes to at once, used to size the decode buffer
const TYPICAL_FILTER_COUNT: usize = 4;

/// Return codes a SUBACK typically carries, used to size the decode buffer
const TYPICAL_RETURN_CODE_COUNT: usize = 8;

/// A single topic filter with its requested QoS [MQTT-3.8.3]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SubscribeFilter {
    /// Topic filter string (may contain wildcards `+` and `#`)
    pub topic: String,
    /// Maximum QoS level the client wishes to receive
    pub qos: QoS,
}

impl SubscribeFilter {
    /// Create a filter for `topic` at `qos`
    pub fn new(topic: String, qos: QoS) -> Self {
        Self { topic, qos }
    }
}

impl From<(&str, QoS)> for SubscribeFilter {
    fn from((topic, qos): (&str, QoS)) -> Self {
        Self {
            qos,
            topic: topic.to_string(),
        }
    }
}

/// SUBSCRIBE packet — client subscribes to one or more topics [MQTT-3.8]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Subscribe {
    /// Packet identifier for request/response correlation
    pub pkid: u16,
    /// List of topic filters with their requested QoS levels
    pub filters: Vec<SubscribeFilter>,
}

impl Subscribe {
    /// Fixed header flags are always 0b0010 [MQTT-3.8.1-1]
    const FLAGS: u8 = 0b0010;

    /// QoS field in a subscription filter occupies 1 byte [MQTT-3.8.3-4]
    const QOS_FIELD_LEN: usize = 1;

    pub(super) fn flags(&self) -> u8 {
        Self::FLAGS
    }

    pub(super) fn encoded_body_len(&self) -> usize {
        PACKET_ID_LEN
            + self
                .filters
                .iter()
                .map(|f| primitives::string_encoded_len(f.topic.len()) + Self::QOS_FIELD_LEN)
                .sum::<usize>()
    }

    pub(super) fn encode_body(&self, buf: &mut BytesMut) -> Result<(), EncodeError> {
        if self.filters.is_empty() {
            return Err(EncodeError::InvalidState {
                reason: "SUBSCRIBE must have at least one filter",
            });
        }

        primitives::write_u16(self.pkid, buf);
        for filter in &self.filters {
            primitives::write_string(&filter.topic, buf)?;
            // Requested QoS occupies bits 1-0; bits 7-2 are reserved and must be 0
            primitives::write_u8(filter.qos as u8, buf);
        }

        Ok(())
    }

    pub(super) fn decode_body(header_flags: u8, mut buf: Bytes) -> Result<Self, DecodeError> {
        if header_flags != Self::FLAGS {
            return Err(DecodeError::InvalidFlags {
                packet_type: PacketType::Subscribe,
                flags: header_flags,
            });
        }

        let pkid = primitives::read_u16(&mut buf)?;

        let mut filters = Vec::with_capacity(TYPICAL_FILTER_COUNT);
        while buf.has_remaining() {
            let topic = primitives::read_string(&mut buf)?;
            let qos_byte = primitives::read_u8(&mut buf)?;
            if qos_byte & 0xFC != 0 {
                return Err(DecodeError::ProtocolError {
                    reason: "SUBSCRIBE QoS field upper 6 bits must be 0",
                });
            }
            filters.push(SubscribeFilter {
                topic,
                qos: QoS::try_from(qos_byte & 0x03)?,
            });
        }

        if filters.is_empty() {
            return Err(DecodeError::ProtocolError {
                reason: "SUBSCRIBE payload must contain at least one filter",
            });
        }

        Ok(Subscribe { pkid, filters })
    }
}

/// SUBACK return code granting a maximum QoS or rejecting the subscription [MQTT-3.9.3]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SubscribeReturnCode {
    /// Subscription granted, capped at the given QoS
    Success(QoS),
    /// Subscription rejected
    Failure,
}

impl SubscribeReturnCode {
    /// Wire byte for this return code [MQTT-3.9.3]
    fn to_byte(self) -> u8 {
        match self {
            Self::Success(qos) => qos as u8,
            Self::Failure => SUBACK_FAILURE,
        }
    }
}

impl TryFrom<u8> for SubscribeReturnCode {
    type Error = DecodeError;

    fn try_from(value: u8) -> Result<Self, Self::Error> {
        match value {
            SUBACK_FAILURE => Ok(Self::Failure),
            // 0x00-0x02 are the granted QoS levels; every other value is undefined here
            0x00..=0x02 => Ok(Self::Success(QoS::try_from(value)?)),
            _ => Err(DecodeError::ProtocolError {
                reason: "SUBACK return code must be 0x00, 0x01, 0x02, or 0x80",
            }),
        }
    }
}

/// SUBACK packet — broker's acknowledgement of a SUBSCRIBE request [MQTT-3.9]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SubAck {
    /// Packet identifier matching the original SUBSCRIBE
    pub pkid: u16,
    /// One return code per topic filter in the original SUBSCRIBE
    pub return_codes: Vec<SubscribeReturnCode>,
}

impl SubAck {
    /// Fixed header flags are always 0b0000 [MQTT-2.2.2, Table 2.2]
    const FLAGS: u8 = 0b0000;

    pub(super) fn flags(&self) -> u8 {
        Self::FLAGS
    }

    pub(super) fn encoded_body_len(&self) -> usize {
        PACKET_ID_LEN + self.return_codes.len()
    }

    pub(super) fn encode_body(&self, buf: &mut BytesMut) -> Result<(), EncodeError> {
        if self.return_codes.is_empty() {
            return Err(EncodeError::InvalidState {
                reason: "SUBACK must have at least one return code",
            });
        }

        primitives::write_u16(self.pkid, buf);
        for rc in &self.return_codes {
            primitives::write_u8(rc.to_byte(), buf);
        }

        Ok(())
    }

    pub(super) fn decode_body(header_flags: u8, mut buf: Bytes) -> Result<Self, DecodeError> {
        if header_flags != Self::FLAGS {
            return Err(DecodeError::InvalidFlags {
                packet_type: PacketType::SubAck,
                flags: header_flags,
            });
        }

        let pkid = primitives::read_u16(&mut buf)?;
        let mut return_codes = Vec::with_capacity(TYPICAL_RETURN_CODE_COUNT);
        while buf.has_remaining() {
            return_codes.push(SubscribeReturnCode::try_from(primitives::read_u8(&mut buf)?)?);
        }

        if return_codes.is_empty() {
            return Err(DecodeError::ProtocolError {
                reason: "SUBACK payload must contain at least one return code",
            });
        }

        Ok(SubAck { pkid, return_codes })
    }
}

/// UNSUBSCRIBE packet — client unsubscribes from one or more topics [MQTT-3.10]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Unsubscribe {
    /// Packet identifier for request/response correlation
    pub pkid: u16,
    /// List of topic filters to unsubscribe from
    pub topics: Vec<String>,
}

impl Unsubscribe {
    /// Fixed header flags are always 0b0010 [MQTT-3.10.1-1]
    const FLAGS: u8 = 0b0010;

    pub(super) fn flags(&self) -> u8 {
        Self::FLAGS
    }

    pub(super) fn encoded_body_len(&self) -> usize {
        PACKET_ID_LEN
            + self
                .topics
                .iter()
                .map(|t| primitives::string_encoded_len(t.len()))
                .sum::<usize>()
    }

    pub(super) fn encode_body(&self, buf: &mut BytesMut) -> Result<(), EncodeError> {
        if self.topics.is_empty() {
            return Err(EncodeError::InvalidState {
                reason: "UNSUBSCRIBE must have at least one topic",
            });
        }

        primitives::write_u16(self.pkid, buf);
        for topic in &self.topics {
            primitives::write_string(topic, buf)?;
        }

        Ok(())
    }

    pub(super) fn decode_body(header_flags: u8, mut buf: Bytes) -> Result<Self, DecodeError> {
        if header_flags != Self::FLAGS {
            return Err(DecodeError::InvalidFlags {
                packet_type: PacketType::Unsubscribe,
                flags: header_flags,
            });
        }

        let pkid = primitives::read_u16(&mut buf)?;

        let mut topics = Vec::with_capacity(TYPICAL_FILTER_COUNT);
        while buf.has_remaining() {
            topics.push(primitives::read_string(&mut buf)?);
        }

        if topics.is_empty() {
            return Err(DecodeError::ProtocolError {
                reason: "UNSUBSCRIBE payload must contain at least one topic",
            });
        }

        Ok(Unsubscribe { pkid, topics })
    }
}

/// UNSUBACK packet — broker's acknowledgement of an UNSUBSCRIBE request [MQTT-3.11]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UnsubAck {
    /// Packet identifier matching the original UNSUBSCRIBE
    pub pkid: u16,
}

impl UnsubAck {
    /// Fixed header flags are always 0b0000 [MQTT-2.2.2, Table 2.2]
    const FLAGS: u8 = 0b0000;

    pub(super) fn flags(&self) -> u8 {
        Self::FLAGS
    }

    pub(super) fn encoded_body_len(&self) -> usize {
        PACKET_ID_LEN
    }

    pub(super) fn encode_body(&self, buf: &mut BytesMut) -> Result<(), EncodeError> {
        primitives::write_u16(self.pkid, buf);
        Ok(())
    }

    pub(super) fn decode_body(header_flags: u8, mut buf: Bytes) -> Result<Self, DecodeError> {
        if header_flags != Self::FLAGS {
            return Err(DecodeError::InvalidFlags {
                packet_type: PacketType::UnsubAck,
                flags: header_flags,
            });
        }

        let pkid = primitives::read_u16(&mut buf)?;
        // The body is defined as exactly one packet identifier [MQTT-3.11.2]
        if !buf.is_empty() {
            return Err(DecodeError::TrailingBytes { count: buf.len() });
        }

        Ok(UnsubAck { pkid })
    }
}

#[cfg(test)]
mod tests {
    use bytes::{Bytes, BytesMut};

    use super::*;
    use crate::v3::Packet;
    use crate::{DecodeError, EncodeError, PacketType, QoS};

    fn roundtrip(packet: Packet) -> Packet {
        let mut buf = BytesMut::new();
        packet.encode(&mut buf).unwrap();
        Packet::decode(&mut buf).unwrap().unwrap()
    }

    #[test]
    fn subscribe_single_filter() {
        let pkt = Packet::Subscribe(Subscribe {
            pkid: 1,
            filters: vec![SubscribeFilter::new("a/b".to_owned(), QoS::AtMostOnce)],
        });
        assert_eq!(roundtrip(pkt.clone()), pkt);
    }

    #[test]
    fn subscribe_multiple_filters() {
        let pkt = Packet::Subscribe(Subscribe {
            pkid: 100,
            filters: vec![
                SubscribeFilter::new("a/+".to_owned(), QoS::AtMostOnce),
                SubscribeFilter::new("b/#".to_owned(), QoS::AtLeastOnce),
                SubscribeFilter::new("c/d".to_owned(), QoS::ExactlyOnce),
            ],
        });
        assert_eq!(roundtrip(pkt.clone()), pkt);
    }

    #[test]
    fn subscribe_invalid_flags() {
        let buf = Bytes::from_static(&[0x00, 0x01, 0x00, 0x01, b'a', 0x00]);
        assert_eq!(
            Subscribe::decode_body(0x00, buf),
            Err(DecodeError::InvalidFlags {
                packet_type: PacketType::Subscribe,
                flags: 0x00,
            })
        );
    }

    #[test]
    fn subscribe_empty_filters() {
        let pkt = Packet::Subscribe(Subscribe {
            pkid: 1,
            filters: vec![],
        });
        let mut buf = BytesMut::new();
        assert_eq!(
            pkt.encode(&mut buf),
            Err(EncodeError::InvalidState {
                reason: "SUBSCRIBE must have at least one filter"
            })
        );
    }

    #[test]
    fn subscribe_decode_empty_payload() {
        // Only pkid, no filters
        let buf = Bytes::from_static(&[0x00, 0x01]);
        assert_eq!(
            Subscribe::decode_body(0x02, buf),
            Err(DecodeError::ProtocolError {
                reason: "SUBSCRIBE payload must contain at least one filter"
            })
        );
    }

    #[test]
    fn subscribe_decode_qos_upper_bits_set() {
        // pkid=1, topic="a"(len=1), qos_byte=0x04 (bit2 set)
        let mut raw = BytesMut::new();
        primitives::write_u16(1, &mut raw);
        primitives::write_string("a", &mut raw).unwrap();
        primitives::write_u8(0x04, &mut raw); // invalid
        let buf = raw.freeze();
        assert_eq!(
            Subscribe::decode_body(0x02, buf),
            Err(DecodeError::ProtocolError {
                reason: "SUBSCRIBE QoS field upper 6 bits must be 0"
            })
        );
    }

    #[test]
    fn suback_all_success() {
        let pkt = Packet::SubAck(SubAck {
            pkid: 1,
            return_codes: vec![
                SubscribeReturnCode::Success(QoS::AtMostOnce),
                SubscribeReturnCode::Success(QoS::AtLeastOnce),
                SubscribeReturnCode::Success(QoS::ExactlyOnce),
            ],
        });
        assert_eq!(roundtrip(pkt.clone()), pkt);
    }

    #[test]
    fn suback_with_failure() {
        let pkt = Packet::SubAck(SubAck {
            pkid: 10,
            return_codes: vec![
                SubscribeReturnCode::Success(QoS::AtLeastOnce),
                SubscribeReturnCode::Failure,
            ],
        });
        assert_eq!(roundtrip(pkt.clone()), pkt);
    }

    #[test]
    fn suback_invalid_return_code() {
        // pkid=1, return_code=0x03 (invalid)
        let buf = Bytes::from_static(&[0x00, 0x01, 0x03]);
        assert_eq!(
            SubAck::decode_body(0x00, buf),
            Err(DecodeError::ProtocolError {
                reason: "SUBACK return code must be 0x00, 0x01, 0x02, or 0x80"
            })
        );
    }

    #[test]
    fn suback_empty_return_codes() {
        // Only pkid, no return codes
        let buf = Bytes::from_static(&[0x00, 0x01]);
        assert_eq!(
            SubAck::decode_body(0x00, buf),
            Err(DecodeError::ProtocolError {
                reason: "SUBACK payload must contain at least one return code"
            })
        );
    }

    #[test]
    fn suback_encode_empty_return_codes() {
        let pkt = Packet::SubAck(SubAck {
            pkid: 1,
            return_codes: vec![],
        });
        let mut buf = BytesMut::new();
        assert_eq!(
            pkt.encode(&mut buf),
            Err(EncodeError::InvalidState {
                reason: "SUBACK must have at least one return code"
            })
        );
    }

    #[test]
    fn unsubscribe_single_topic() {
        let pkt = Packet::Unsubscribe(Unsubscribe {
            pkid: 5,
            topics: vec!["a/b".to_owned()],
        });
        assert_eq!(roundtrip(pkt.clone()), pkt);
    }

    #[test]
    fn unsubscribe_multiple_topics() {
        let pkt = Packet::Unsubscribe(Unsubscribe {
            pkid: 99,
            topics: vec!["x".to_owned(), "y/z".to_owned(), "#".to_owned()],
        });
        assert_eq!(roundtrip(pkt.clone()), pkt);
    }

    #[test]
    fn unsubscribe_invalid_flags() {
        let buf = Bytes::from_static(&[0x00, 0x01, 0x00, 0x01, b'a']);
        assert_eq!(
            Unsubscribe::decode_body(0x00, buf),
            Err(DecodeError::InvalidFlags {
                packet_type: PacketType::Unsubscribe,
                flags: 0x00,
            })
        );
    }

    #[test]
    fn unsubscribe_empty_topics() {
        let pkt = Packet::Unsubscribe(Unsubscribe {
            pkid: 1,
            topics: vec![],
        });
        let mut buf = BytesMut::new();
        assert_eq!(
            pkt.encode(&mut buf),
            Err(EncodeError::InvalidState {
                reason: "UNSUBSCRIBE must have at least one topic"
            })
        );
    }

    #[test]
    fn unsubscribe_decode_empty_payload() {
        let buf = Bytes::from_static(&[0x00, 0x01]);
        assert_eq!(
            Unsubscribe::decode_body(0x02, buf),
            Err(DecodeError::ProtocolError {
                reason: "UNSUBSCRIBE payload must contain at least one topic"
            })
        );
    }

    #[test]
    fn unsuback_roundtrip() {
        let pkt = Packet::UnsubAck(UnsubAck { pkid: 7 });
        assert_eq!(roundtrip(pkt.clone()), pkt);
    }

    #[test]
    fn unsuback_invalid_flags() {
        let buf = Bytes::from_static(&[0x00, 0x01]);
        assert_eq!(
            UnsubAck::decode_body(0x01, buf),
            Err(DecodeError::InvalidFlags {
                packet_type: PacketType::UnsubAck,
                flags: 0x01,
            })
        );
    }

    #[test]
    fn unsuback_trailing_bytes() {
        let buf = Bytes::from_static(&[0x00, 0x01, 0xFF]);
        assert_eq!(
            UnsubAck::decode_body(0x00, buf),
            Err(DecodeError::TrailingBytes { count: 1 })
        );
    }
}
