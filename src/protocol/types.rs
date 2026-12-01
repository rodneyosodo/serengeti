use crate::error::MqttError;
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use std::sync::Arc;

pub type ClientId = String;
pub type Topic = String;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[allow(clippy::enum_variant_names)]
pub enum QoS {
    AtMostOnce = 0,
    AtLeastOnce = 1,
    ExactlyOnce = 2,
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

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Message {
    pub topic: Arc<str>,
    pub payload: Bytes,
    pub qos: QoS,
    pub retain: bool,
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
    fn test_message_creation() {
        let message = Message {
            topic: Arc::from("test/topic"),
            payload: bytes::Bytes::from("payload"),
            qos: QoS::AtLeastOnce,
            retain: false,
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
        };

        let cloned = message.clone();

        assert_eq!(cloned.topic, message.topic);
        assert_eq!(cloned.payload, message.payload);
        assert_eq!(cloned.qos, message.qos);
        assert_eq!(cloned.retain, message.retain);
    }
}
