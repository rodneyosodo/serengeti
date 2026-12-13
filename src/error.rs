use thiserror::Error;

#[derive(Debug, Error)]
pub enum MqttError {
    #[error("Invalid packet type: {0}")]
    InvalidPacketType(u8),
    #[error("Invalid protocol: {0}")]
    InvalidProtocol(String),
    #[error("Malformed packet")]
    MalformedPacket,
    #[error("IO error: {0}")]
    Io(#[from] std::io::Error),
    #[error("Unsupported QoS level: {0}")]
    UnsupportedQoS(u8),
    #[error("Client disconnected")]
    Disconnected,
    #[error("Config error: {0}")]
    ConfigError(String),
    #[error("Not authorized: {0}")]
    NotAuthorized(String),
    #[error("Unsupported protocol version: {0}")]
    UnsupportedProtocolVersion(u8),
    #[error("Protocol error")]
    ProtocolError,
    #[error("Malformed property: {0}")]
    MalformedProperty(u8),
    #[error("Packet too large")]
    PacketTooLarge,
}
