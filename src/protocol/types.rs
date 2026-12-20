//! MQTT protocol wire types, QoS, subscription options, messages and reason codes.

use crate::error::MqttError;
use crate::protocol::properties::PublishProperties;
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use std::sync::Arc;

/// MQTT client identifier (a UTF-8 string).
pub type ClientId = String;
/// MQTT topic name or filter (a UTF-8 string).
pub type Topic = String;

/// MQTT protocol version negotiated by the CONNECT Protocol Level
/// byte (spec 3.1.2.2): 4 = MQTT 3.1.1, 5 = MQTT 5.0.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ProtocolVersion {
    /// MQTT 3.1.1 (protocol level 4).
    #[default]
    Mqtt311 = 4,
    /// MQTT 5.0 (protocol level 5).
    Mqtt5 = 5,
}

impl ProtocolVersion {
    /// Wire protocol level byte (4 or 5).
    pub fn level(self) -> u8 {
        self as u8
    }

    /// Parse a protocol level byte from CONNECT.
    pub fn from_level(level: u8) -> Option<Self> {
        match level {
            4 => Some(Self::Mqtt311),
            5 => Some(Self::Mqtt5),
            _ => None,
        }
    }

    /// Whether this is MQTT 5.0.
    pub fn is_v5(self) -> bool {
        matches!(self, Self::Mqtt5)
    }
}

/// MQTT 5.0 Reason Codes used by this broker (spec Table 2-1 in
/// section 2.4). CONNACK/SUBACK/UNSUBACK/PUBACK-family packets reuse
/// the same numeric space per packet type.
pub mod reason_code {
    /// Success / normal disconnection / granted QoS 0 (0x00).
    pub const SUCCESS: u8 = 0x00;
    pub const NORMAL_DISCONNECTION: u8 = 0x00;
    pub const GRANTED_QOS_0: u8 = 0x00;
    pub const GRANTED_QOS_1: u8 = 0x01;
    pub const GRANTED_QOS_2: u8 = 0x02;
    pub const DISCONNECT_WITH_WILL: u8 = 0x04;
    pub const NO_SUBSCRIPTION_EXISTED: u8 = 0x11;
    pub const CONTINUE_AUTHENTICATION: u8 = 0x18;
    pub const RE_AUTHENTICATE: u8 = 0x19;
    pub const UNSPECIFIED_ERROR: u8 = 0x80;
    pub const MALFORMED_PACKET: u8 = 0x81;
    pub const PROTOCOL_ERROR: u8 = 0x82;
    pub const IMPLEMENTATION_SPECIFIC_ERROR: u8 = 0x83;
    pub const UNSUPPORTED_PROTOCOL_VERSION: u8 = 0x84;
    pub const CLIENT_IDENTIFIER_NOT_VALID: u8 = 0x85;
    pub const BAD_USERNAME_OR_PASSWORD: u8 = 0x86;
    pub const NOT_AUTHORIZED: u8 = 0x87;
    pub const SERVER_UNAVAILABLE: u8 = 0x88;
    pub const SERVER_BUSY: u8 = 0x89;
    pub const BANNED: u8 = 0x8A;
    pub const SERVER_SHUTTING_DOWN: u8 = 0x8B;
    pub const BAD_AUTHENTICATION_METHOD: u8 = 0x8C;
    pub const KEEP_ALIVE_TIMEOUT: u8 = 0x8D;
    pub const SESSION_TAKEN_OVER: u8 = 0x8E;
    pub const TOPIC_FILTER_INVALID: u8 = 0x8F;
    pub const TOPIC_NAME_INVALID: u8 = 0x90;
    pub const PACKET_IDENTIFIER_IN_USE: u8 = 0x91;
    pub const PACKET_IDENTIFIER_NOT_FOUND: u8 = 0x92;
    pub const RECEIVE_MAXIMUM_EXCEEDED: u8 = 0x93;
    pub const TOPIC_ALIAS_INVALID: u8 = 0x94;
    pub const PACKET_TOO_LARGE: u8 = 0x95;
    pub const MESSAGE_RATE_TOO_HIGH: u8 = 0x96;
    pub const QUOTA_EXCEEDED: u8 = 0x97;
    pub const ADMINISTRATIVE_ACTION: u8 = 0x98;
    pub const PAYLOAD_FORMAT_INVALID: u8 = 0x99;
    pub const RETAIN_NOT_SUPPORTED: u8 = 0x9A;
    pub const QOS_NOT_SUPPORTED: u8 = 0x9B;
    pub const USE_ANOTHER_SERVER: u8 = 0x9C;
    pub const SERVER_MOVED: u8 = 0x9D;
    pub const SHARED_SUBSCRIPTIONS_NOT_SUPPORTED: u8 = 0x9E;
    pub const CONNECTION_RATE_EXCEEDED: u8 = 0x9F;
    pub const UNSPECIFIED: u8 = 0x80;
}

/// MQTT Quality of Service level.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[allow(clippy::enum_variant_names)]
pub enum QoS {
    /// Fire and forget (QoS 0).
    #[default]
    AtMostOnce = 0,
    /// Acknowledged delivery with possible duplicates (QoS 1).
    AtLeastOnce = 1,
    /// Four-part handshake for exactly-once delivery (QoS 2).
    ExactlyOnce = 2,
}

impl QoS {
    /// The lesser of two QoS levels (3.8.3.1 Maximum QoS rule).
    pub fn min(self, other: QoS) -> QoS {
        if (self as u8) <= (other as u8) {
            self
        } else {
            other
        }
    }
}

impl TryFrom<u8> for QoS {
    type Error = MqttError;

    fn try_from(value: u8) -> Result<Self, Self::Error> {
        match value {
            0 => Ok(QoS::AtMostOnce),
            1 => Ok(QoS::AtLeastOnce),
            2 => Ok(QoS::ExactlyOnce),
            _ => Err(MqttError::UnsupportedQoS(value)),
        }
    }
}

/// MQTT 5.0 Retain Handling subscription option (3.8.3.1 bits 4-5):
/// controls whether retained messages are sent when a subscription
/// is established.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub enum RetainHandling {
    /// 0: send retained messages at subscribe time.
    #[default]
    SendAtSubscribe = 0,
    /// 1: send retained messages only if the subscription is new.
    SendIfNewSubscription = 1,
    /// 2: never send retained messages at subscribe time.
    NeverSend = 2,
}

impl TryFrom<u8> for RetainHandling {
    type Error = MqttError;

    fn try_from(value: u8) -> Result<Self, Self::Error> {
        match value {
            0 => Ok(Self::SendAtSubscribe),
            1 => Ok(Self::SendIfNewSubscription),
            2 => Ok(Self::NeverSend),
            // Value 3 is reserved: Protocol Error [MQTT-3.8.3-6].
            _ => Err(MqttError::ProtocolError),
        }
    }
}

/// The per-subscription options of an MQTT 5.0 SUBSCRIBE (3.8.3.1),
/// also used as the stored subscription state for 3.1.1 subscriptions
/// (which carry only a Maximum QoS).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct SubscriptionOptions {
    /// Maximum QoS granted for matching publishes.
    pub qos: QoS,
    /// MQTT 5.0 No Local: do not deliver messages published by this client.
    pub no_local: bool,
    /// MQTT 5.0 Retain As Published: preserve the incoming RETAIN flag.
    pub retain_as_published: bool,
    /// MQTT 5.0 Retain Handling option.
    pub retain_handling: RetainHandling,
    /// Subscription Identifier from the SUBSCRIBE Properties
    /// (3.8.2.1.2), attached to every filter of that SUBSCRIBE packet
    /// and echoed on matching forwarded PUBLISH packets.
    #[serde(default)]
    pub subscription_identifier: Option<u32>,
}

impl Default for SubscriptionOptions {
    /// Legacy default for subscriptions registered without explicit
    /// options (programmatic `add_subscription` callers): preserves
    /// the pre-5.0 behaviour of delivering at the published QoS.
    fn default() -> Self {
        Self {
            qos: QoS::ExactlyOnce,
            no_local: false,
            retain_as_published: false,
            retain_handling: RetainHandling::SendAtSubscribe,
            subscription_identifier: None,
        }
    }
}

impl SubscriptionOptions {
    /// Decode the single Subscription Options byte (3.8.3.1).
    /// Reserved bits 6-7 and a Maximum QoS of 3 are Protocol Errors;
    /// callers convert those to a DISCONNECT with Reason Code 0x82.
    pub fn from_options_byte(byte: u8, shared: bool) -> Result<Self, MqttError> {
        if byte & 0xC0 != 0 {
            return Err(MqttError::ProtocolError);
        }
        let qos = QoS::try_from(byte & 0x03).map_err(|_| MqttError::ProtocolError)?;
        let no_local = byte & 0x04 != 0;
        if shared && no_local {
            // Protocol Error [MQTT-3.8.3-4].
            return Err(MqttError::ProtocolError);
        }
        Ok(Self {
            qos,
            no_local,
            retain_as_published: byte & 0x08 != 0,
            retain_handling: RetainHandling::try_from((byte >> 4) & 0x03)?,
            subscription_identifier: None,
        })
    }

    /// Encode these options back into the options byte, assuming the
    /// subscription is not shared (No Local on a shared subscription
    /// is a Protocol Error and is never stored).
    pub fn to_options_byte(self) -> u8 {
        (self.qos as u8)
            | u8::from(self.no_local) << 2
            | u8::from(self.retain_as_published) << 3
            | (self.retain_handling as u8) << 4
    }
}

/// Wall-clock milliseconds since the Unix epoch (for Message Expiry
/// bookkeeping, which must survive retained-storage round-trips).
pub fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// A routed or retained MQTT application message.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Message {
    /// Topic the message was published to.
    pub topic: Arc<str>,
    /// Application payload bytes.
    pub payload: Bytes,
    /// Publish QoS level.
    pub qos: QoS,
    /// Whether this is a retained message.
    pub retain: bool,
    /// Application-message properties (MQTT 5.0 PUBLISH properties):
    /// payload format, message expiry, content type, response topic,
    /// correlation data and user properties are passed through to
    /// subscribers. Topic Alias / Subscription Identifiers in here
    /// are delivery-scoped and are rewritten per receiving connection.
    #[serde(default)]
    pub properties: PublishProperties,
    /// Broker receipt time (unix ms) used for Message Expiry Interval
    /// accounting. 0 means "unknown" (no expiry accounting).
    #[serde(default)]
    pub published_at_ms: u64,
}

impl Message {
    /// Construct a message with no MQTT 5.0 properties.
    pub fn new(topic: Arc<str>, payload: Bytes, qos: QoS, retain: bool) -> Self {
        Self {
            topic,
            payload,
            qos,
            retain,
            properties: PublishProperties::default(),
            published_at_ms: 0,
        }
    }

    /// Whether the Message Expiry Interval (if any) has elapsed at
    /// `now_ms` (unix ms). Messages without an expiry never expire.
    pub fn is_expired_at(&self, now_ms: u64) -> bool {
        match (
            self.properties.message_expiry_interval,
            self.published_at_ms,
        ) {
            (Some(interval_secs), published_at) if published_at > 0 => {
                now_ms >= published_at.saturating_add(u64::from(interval_secs) * 1000)
            }
            _ => false,
        }
    }

    /// Seconds of validity remaining at `now_ms`, for rewriting the
    /// Message Expiry Interval on delivery to a (possibly much later)
    /// subscriber. `None` when the message carries no expiry.
    pub fn remaining_expiry_secs_at(&self, now_ms: u64) -> Option<u32> {
        let interval = self.properties.message_expiry_interval?;
        if self.published_at_ms == 0 || now_ms == 0 {
            return Some(interval);
        }
        let elapsed_secs = now_ms.saturating_sub(self.published_at_ms) / 1000;
        Some(interval.saturating_sub(elapsed_secs.min(u64::from(u32::MAX)) as u32))
    }
}

impl Default for Message {
    fn default() -> Self {
        Self {
            topic: Arc::from(""),
            payload: Bytes::new(),
            qos: QoS::AtMostOnce,
            retain: false,
            properties: PublishProperties::default(),
            published_at_ms: 0,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_qos_values() {
        assert_eq!(QoS::AtMostOnce as u8, 0);
        assert_eq!(QoS::AtLeastOnce as u8, 1);
        assert_eq!(QoS::ExactlyOnce as u8, 2);
    }

    #[test]
    fn test_qos_equality() {
        assert_eq!(QoS::AtMostOnce, QoS::AtMostOnce);
        assert_eq!(QoS::AtLeastOnce, QoS::AtLeastOnce);
        assert_eq!(QoS::ExactlyOnce, QoS::ExactlyOnce);
    }

    #[test]
    fn test_qos_inequality() {
        assert_ne!(QoS::AtMostOnce, QoS::AtLeastOnce);
        assert_ne!(QoS::AtLeastOnce, QoS::ExactlyOnce);
        assert_ne!(QoS::ExactlyOnce, QoS::AtMostOnce);
    }

    #[test]
    fn test_qos_try_from_valid() {
        assert_eq!(QoS::try_from(0u8).unwrap(), QoS::AtMostOnce);
        assert_eq!(QoS::try_from(1u8).unwrap(), QoS::AtLeastOnce);
        assert_eq!(QoS::try_from(2u8).unwrap(), QoS::ExactlyOnce);
    }

    #[test]
    fn test_qos_try_from_invalid() {
        assert!(QoS::try_from(3u8).is_err());
        assert!(QoS::try_from(255u8).is_err());
    }

    #[test]
    fn test_qos_min() {
        assert_eq!(QoS::ExactlyOnce.min(QoS::AtMostOnce), QoS::AtMostOnce);
        assert_eq!(QoS::AtLeastOnce.min(QoS::ExactlyOnce), QoS::AtLeastOnce);
        assert_eq!(QoS::AtMostOnce.min(QoS::AtLeastOnce), QoS::AtMostOnce);
    }

    #[test]
    fn test_protocol_version_levels() {
        assert_eq!(ProtocolVersion::Mqtt311.level(), 4);
        assert_eq!(ProtocolVersion::Mqtt5.level(), 5);
        assert_eq!(
            ProtocolVersion::from_level(4),
            Some(ProtocolVersion::Mqtt311)
        );
        assert_eq!(ProtocolVersion::from_level(5), Some(ProtocolVersion::Mqtt5));
        assert_eq!(ProtocolVersion::from_level(3), None);
        assert_eq!(ProtocolVersion::from_level(6), None);
        assert!(ProtocolVersion::Mqtt5.is_v5());
        assert!(!ProtocolVersion::Mqtt311.is_v5());
        assert_eq!(ProtocolVersion::default(), ProtocolVersion::Mqtt311);
    }

    #[test]
    fn test_subscription_options_byte_roundtrip() {
        let opts = SubscriptionOptions {
            qos: QoS::AtLeastOnce,
            no_local: true,
            retain_as_published: true,
            retain_handling: RetainHandling::SendIfNewSubscription,
            subscription_identifier: None,
        };
        assert_eq!(opts.to_options_byte(), 0x1D);
        assert_eq!(
            SubscriptionOptions::from_options_byte(0x1D, false).unwrap(),
            opts
        );
        // QoS 3, reserved bits, Retain Handling 3 and No Local on a
        // shared subscription are all Protocol Errors.
        assert!(matches!(
            SubscriptionOptions::from_options_byte(0x03, false),
            Err(MqttError::ProtocolError)
        ));
        assert!(matches!(
            SubscriptionOptions::from_options_byte(0x40, false),
            Err(MqttError::ProtocolError)
        ));
        assert!(matches!(
            SubscriptionOptions::from_options_byte(0x30, false),
            Err(MqttError::ProtocolError)
        ));
        assert!(matches!(
            SubscriptionOptions::from_options_byte(0x04, true),
            Err(MqttError::ProtocolError)
        ));
    }

    #[test]
    fn test_message_creation() {
        let message = Message {
            topic: Arc::from("test/topic"),
            payload: bytes::Bytes::from("payload"),
            qos: QoS::AtLeastOnce,
            retain: false,
            ..Default::default()
        };

        assert_eq!(message.topic.as_ref(), "test/topic");
        assert_eq!(message.payload, bytes::Bytes::from("payload"));
        assert_eq!(message.qos, QoS::AtLeastOnce);
        assert!(!message.retain);
    }

    #[test]
    fn test_message_clone() {
        let message = Message {
            topic: Arc::from("test/topic"),
            payload: bytes::Bytes::from("payload"),
            qos: QoS::AtLeastOnce,
            retain: false,
            ..Default::default()
        };

        let cloned = message.clone();

        assert_eq!(cloned.topic, message.topic);
        assert_eq!(cloned.payload, message.payload);
        assert_eq!(cloned.qos, message.qos);
        assert_eq!(cloned.retain, message.retain);
    }

    #[test]
    fn test_message_expiry_accounting() {
        let mut message = Message::new(
            Arc::from("t"),
            Bytes::from_static(b"x"),
            QoS::AtMostOnce,
            false,
        );
        // No expiry interval: never expires.
        message.published_at_ms = 1_000_000;
        assert!(!message.is_expired_at(u64::MAX - 1));
        assert_eq!(message.remaining_expiry_secs_at(u64::MAX - 1), None);

        message.properties.message_expiry_interval = Some(60);
        assert!(!message.is_expired_at(1_000_000 + 59_999));
        assert!(message.is_expired_at(1_000_000 + 60_000));
        assert_eq!(
            message.remaining_expiry_secs_at(1_000_000 + 15_000),
            Some(45)
        );
        assert_eq!(
            message.remaining_expiry_secs_at(1_000_000 + 60_000),
            Some(0)
        );
    }
}
