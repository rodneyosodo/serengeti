//! Error types returned by the broker, protocol codec and storage layers.

use thiserror::Error;

/// Errors returned by Serengeti operations.
#[derive(Debug, Error)]
pub enum MqttError {
    /// Packet type byte is not a valid MQTT control packet type.
    #[error("Invalid packet type: {0}")]
    InvalidPacketType(u8),
    /// CONNECT protocol name was not `MQTT` (or legacy `MQIsdp`).
    #[error("Invalid protocol: {0}")]
    InvalidProtocol(String),
    /// Packet could not be decoded or violated MQTT framing rules.
    #[error("Malformed packet")]
    MalformedPacket,
    /// Underlying I/O failure.
    #[error("IO error: {0}")]
    Io(#[from] std::io::Error),
    /// QoS value other than 0, 1, or 2.
    #[error("Unsupported QoS level: {0}")]
    UnsupportedQoS(u8),
    /// The client connection closed or was removed.
    #[error("Client disconnected")]
    Disconnected,
    /// Invalid broker/auth/storage configuration.
    #[error("Config error: {0}")]
    ConfigError(String),
    /// Client is not authenticated or is denied by ACLs.
    #[error("Not authorized: {0}")]
    NotAuthorized(String),
    /// CONNECT protocol level is not supported (4 and 5 are supported).
    #[error("Unsupported protocol version: {0}")]
    UnsupportedProtocolVersion(u8),
    /// Packet violated an MQTT protocol rule.
    #[error("Protocol error")]
    ProtocolError,
    /// MQTT property id is unknown or malformed.
    #[error("Malformed property: {0}")]
    MalformedProperty(u8),
    /// Packet exceeds the configured maximum size.
    #[error("Packet too large")]
    PacketTooLarge,
}
