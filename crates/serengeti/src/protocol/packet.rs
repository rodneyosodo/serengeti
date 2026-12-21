//! MQTT 3.1.1 and 5.0 packet decoding/encoding and topic validation.
//!
//! [`Packet`] represents every MQTT control packet. [`Packet::decode`] /
//! [`Packet::decode_with_version`] parse one frame from a [`BytesMut`] (returning
//! `Ok(None)` when more bytes are needed) and [`Packet::encode`] writes a frame
//! into a buffer. Topic-name and topic-filter validators enforce the MQTT
//! wildcard/level rules.

use crate::{
    error::MqttError,
    protocol::{
        properties::{
            AckProperties, AuthProperties, ConnackProperties, ConnectProperties,
            DisconnectProperties, PublishProperties, SubscribeProperties, UnsubscribeProperties,
            WillProperties, validate_utf8_string,
        },
        types::{ProtocolVersion, QoS, SubscriptionOptions},
    },
};
use bytes::{Buf, BufMut, Bytes, BytesMut};
use std::sync::Arc;
use tracing::debug;

/// Last Will Testament payload from CONNECT, including MQTT 5.0 Will
/// Properties (3.1.3.2). For 3.1.1 clients `properties` is default.
#[derive(Debug, Clone, Default)]
pub struct WillMessage {
    /// Will topic (UTF-8 bytes).
    pub topic: Bytes,
    /// Will payload.
    pub message: Bytes,
    /// Will QoS.
    pub qos: QoS,
    /// Will retain flag.
    pub retain: bool,
    /// MQTT 5.0 Will Properties (default/empty for MQTT 3.1.1).
    pub properties: WillProperties,
}

/// One topic filter entry of a SUBSCRIBE packet. For MQTT 3.1.1 only
/// `options.qos` is meaningful; for MQTT 5.0 the full options byte
/// (3.8.3.1) is decoded into `options`.
#[derive(Debug, Clone, PartialEq)]
pub struct SubscriptionRequest {
    /// Topic filter to subscribe to (may include `+`/`#` or `$share/<group>/`).
    pub topic_filter: String,
    /// Requested QoS and MQTT 5.0 subscription options.
    pub options: SubscriptionOptions,
}

impl SubscriptionRequest {
    /// Create a subscription request for `topic_filter` at `qos`.
    pub fn new(topic_filter: impl Into<String>, qos: QoS) -> Self {
        Self {
            topic_filter: topic_filter.into(),
            options: SubscriptionOptions {
                qos,
                ..Default::default()
            },
        }
    }
}

/// Any MQTT 3.1.1 or 5.0 control packet with its decoded fields.
#[derive(Debug, Clone)]
pub enum Packet {
    /// CONNECT (client request to open a session).
    Connect {
        protocol_version: ProtocolVersion,
        keep_alive: u16,
        client_id: String,
        /// MQTT 3.1.1 Clean Session (bit 1) / MQTT 5.0 Clean Start
        /// (bit 1): same wire bit, version-dependent session rules.
        clean_start: bool,
        username: Option<String>,
        /// 3.1.1: UTF-8 string. 5.0: Binary Data (decoded lossily;
        /// broker credentials are textual in practice).
        password: Option<String>,
        will: Option<WillMessage>,
        properties: ConnectProperties,
    },
    ConnAck {
        session_present: bool,
        /// MQTT 3.1.1 return code when `protocol_version` is
        /// `Mqtt311`; MQTT 5.0 Connect Reason Code when `Mqtt5`.
        reason_code: u8,
        protocol_version: ProtocolVersion,
        properties: ConnackProperties,
    },
    Publish {
        topic: Arc<str>,
        qos: QoS,
        retain: bool,
        dup: bool,
        payload: Bytes,
        packet_id: Option<u16>,
        properties: PublishProperties,
        protocol_version: ProtocolVersion,
    },
    PubAck {
        packet_id: u16,
        reason_code: u8,
        properties: AckProperties,
    },
    PubRec {
        packet_id: u16,
        reason_code: u8,
        properties: AckProperties,
    },
    PubRel {
        packet_id: u16,
        reason_code: u8,
        properties: AckProperties,
    },
    PubComp {
        packet_id: u16,
        reason_code: u8,
        properties: AckProperties,
    },
    Subscribe {
        packet_id: u16,
        topics: Vec<SubscriptionRequest>,
        properties: SubscribeProperties,
        protocol_version: ProtocolVersion,
    },
    SubAck {
        packet_id: u16,
        /// 3.1.1 return codes / 5.0 Reason Codes, one per filter.
        reason_codes: Vec<u8>,
        properties: AckProperties,
        protocol_version: ProtocolVersion,
    },
    Unsubscribe {
        packet_id: u16,
        topics: Vec<String>,
        properties: UnsubscribeProperties,
        protocol_version: ProtocolVersion,
    },
    UnsubAck {
        packet_id: u16,
        /// MQTT 5.0 Reason Codes, one per filter (empty for 3.1.1).
        reason_codes: Vec<u8>,
        properties: AckProperties,
        protocol_version: ProtocolVersion,
    },
    PingReq,
    PingResp,
    Disconnect {
        reason_code: u8,
        properties: DisconnectProperties,
        protocol_version: ProtocolVersion,
    },
    /// MQTT 5.0 AUTH (3.15), the enhanced-authentication exchange.
    Auth {
        reason_code: u8,
        properties: AuthProperties,
    },
}

impl Packet {
    /// Convenience constructor for a minimal CONNACK.
    pub fn connack(
        session_present: bool,
        reason_code: u8,
        protocol_version: ProtocolVersion,
    ) -> Self {
        Self::ConnAck {
            session_present,
            reason_code,
            protocol_version,
            properties: ConnackProperties::default(),
        }
    }

    /// Convenience constructor for a 3.1.1-style PUBLISH.
    pub fn publish(
        topic: Arc<str>,
        qos: QoS,
        retain: bool,
        payload: Bytes,
        packet_id: Option<u16>,
    ) -> Self {
        Self::Publish {
            topic,
            qos,
            retain,
            dup: false,
            payload,
            packet_id,
            properties: PublishProperties::default(),
            protocol_version: ProtocolVersion::Mqtt311,
        }
    }

    /// Convenience constructor for a PUBACK with reason code 0 and no properties.
    pub fn puback(packet_id: u16) -> Self {
        Self::PubAck {
            packet_id,
            reason_code: 0,
            properties: AckProperties::default(),
        }
    }

    /// Convenience constructor for a PUBREC with reason code 0 and no properties.
    pub fn pubrec(packet_id: u16) -> Self {
        Self::PubRec {
            packet_id,
            reason_code: 0,
            properties: AckProperties::default(),
        }
    }

    /// Convenience constructor for a PUBREL with reason code 0 and no properties.
    pub fn pubrel(packet_id: u16) -> Self {
        Self::PubRel {
            packet_id,
            reason_code: 0,
            properties: AckProperties::default(),
        }
    }

    /// Convenience constructor for a PUBCOMP with reason code 0 and no properties.
    pub fn pubcomp(packet_id: u16) -> Self {
        Self::PubComp {
            packet_id,
            reason_code: 0,
            properties: AckProperties::default(),
        }
    }

    /// Convenience constructor for a normal DISCONNECT (reason code 0).
    pub fn disconnect(protocol_version: ProtocolVersion) -> Self {
        Self::Disconnect {
            reason_code: 0,
            properties: DisconnectProperties::default(),
            protocol_version,
        }
    }

    /// Decode one frame from `buf`, treating non-CONNECT packets as MQTT 3.1.1.
    ///
    /// Returns `Ok(None)` when `buf` does not yet contain a complete packet.
    pub fn decode(buf: &mut BytesMut) -> Result<Option<Self>, MqttError> {
        Self::decode_with_version(buf, None)
    }

    /// Decode one frame using the negotiated protocol version for packets that
    /// do not carry a version byte (everything except CONNECT).
    ///
    /// `None` means MQTT 3.1.1. Returns `Ok(None)` when more data is needed.
    pub fn decode_with_version(
        buf: &mut BytesMut,
        negotiated: Option<ProtocolVersion>,
    ) -> Result<Option<Self>, MqttError> {
        if buf.len() < 2 {
            return Ok(None);
        }

        let first_byte = buf[0];
        let packet_type = (first_byte >> 4) & 0x0F;
        let flags = first_byte & 0x0F;

        let (remaining_length, length_bytes) = decode_remaining_length(&buf[1..])?;
        if remaining_length.is_none() {
            return Ok(None);
        }
        let remaining_length = remaining_length.unwrap();
        let total_len = 1 + length_bytes + remaining_length;

        if buf.len() < total_len {
            return Ok(None);
        }

        // Fixed-header reserved-flag validation (spec section 2.1.3):
        // most packet types require 0000, SUBSCRIBE/UNSUBSCRIBE/PUBREL
        // require 0010. PUBLISH carries DUP/QoS/RETAIN in its flags.
        match packet_type {
            1 | 2 | 4 | 5 | 7 | 9 | 11 | 12 | 13 | 14 | 15 => {
                if flags != 0 {
                    return Err(MqttError::MalformedPacket);
                }
            }
            6 | 8 | 10 => {
                if flags != 0x02 {
                    return Err(MqttError::MalformedPacket);
                }
            }
            3 => {}
            _ => return Err(MqttError::InvalidPacketType(packet_type)),
        }

        buf.advance(1 + length_bytes);
        // Decode from an exact frame body so decoders can never read
        // into (or leave behind) bytes of the following pipelined
        // packet, and always consume the whole frame.
        let mut body = buf.split_to(remaining_length);

        // CONNECT self-describes its version; every other packet uses
        // the connection's negotiated version.
        let version = if packet_type == 1 {
            None
        } else {
            Some(negotiated.unwrap_or_default())
        };

        match packet_type {
            1 => decode_connect(&mut body).map(Some),
            2 => decode_connack(&mut body, version.unwrap_or_default()).map(Some),
            3 => decode_publish(&mut body, flags, version.unwrap_or_default()).map(Some),
            4 => decode_ack(&mut body, version.unwrap_or_default(), AckKind::PubAck).map(Some),
            5 => decode_ack(&mut body, version.unwrap_or_default(), AckKind::PubRec).map(Some),
            6 => decode_ack(&mut body, version.unwrap_or_default(), AckKind::PubRel).map(Some),
            7 => decode_ack(&mut body, version.unwrap_or_default(), AckKind::PubComp).map(Some),
            8 => decode_subscribe(&mut body, version.unwrap_or_default()).map(Some),
            9 => decode_suback(&mut body, version.unwrap_or_default()).map(Some),
            10 => decode_unsubscribe(&mut body, version.unwrap_or_default()).map(Some),
            11 => decode_unsuback(&mut body, version.unwrap_or_default()).map(Some),
            12 => Ok(Some(Packet::PingReq)),
            13 => Ok(Some(Packet::PingResp)),
            14 => decode_disconnect(&mut body, version.unwrap_or_default()).map(Some),
            15 => {
                if version.unwrap_or_default().is_v5() {
                    decode_auth(&mut body).map(Some)
                } else {
                    Err(MqttError::InvalidPacketType(packet_type))
                }
            }
            _ => Err(MqttError::InvalidPacketType(packet_type)),
        }
    }

    pub fn encode(&self, buf: &mut BytesMut) {
        match self {
            Packet::ConnAck {
                session_present,
                reason_code,
                protocol_version,
                properties,
            } => {
                buf.put_u8(0x20);
                if protocol_version.is_v5() {
                    let mut tail = BytesMut::new();
                    tail.put_u8(if *session_present { 1 } else { 0 });
                    tail.put_u8(*reason_code);
                    properties.encode_into(&mut tail);
                    encode_remaining_length(buf, tail.len());
                    buf.extend_from_slice(&tail);
                } else {
                    buf.put_u8(2);
                    buf.put_u8(if *session_present { 1 } else { 0 });
                    buf.put_u8(*reason_code);
                }
            }
            Packet::SubAck {
                packet_id,
                reason_codes,
                properties,
                protocol_version,
            } => {
                buf.put_u8(0x90);
                let mut tail = BytesMut::new();
                tail.put_u16(*packet_id);
                if protocol_version.is_v5() {
                    properties.encode_into(&mut tail);
                }
                tail.extend_from_slice(reason_codes);
                encode_remaining_length(buf, tail.len());
                buf.extend_from_slice(&tail);
            }
            Packet::UnsubAck {
                packet_id,
                reason_codes,
                properties,
                protocol_version,
            } => {
                buf.put_u8(0xB0);
                let mut tail = BytesMut::new();
                tail.put_u16(*packet_id);
                if protocol_version.is_v5() {
                    properties.encode_into(&mut tail);
                    tail.extend_from_slice(reason_codes);
                }
                encode_remaining_length(buf, tail.len());
                buf.extend_from_slice(&tail);
            }
            Packet::Publish {
                topic,
                qos,
                retain,
                dup,
                payload,
                packet_id,
                properties,
                protocol_version,
            } => {
                // The Topic Name is encoded as given: with a Topic
                // Alias it is empty (3.3.2.3.4), except on the first
                // (binding) publish which carries both. Callers that
                // alias outbound deliveries pass an empty topic.
                let wire_topic_len = topic.len();
                let props_len = if protocol_version.is_v5() {
                    let mut tmp = BytesMut::new();
                    properties.encode_into(&mut tmp);
                    tmp.len()
                } else {
                    0
                };
                buf.reserve(5 + 2 + wire_topic_len + payload.len() + props_len + 2);
                let mut first_byte = 0x30;
                if *dup {
                    first_byte |= 0x08;
                }
                if *retain {
                    first_byte |= 0x01;
                }
                first_byte |= (*qos as u8) << 1;
                buf.put_u8(first_byte);

                let mut remaining_length = 2 + wire_topic_len + payload.len() + props_len;
                if *qos != QoS::AtMostOnce {
                    remaining_length += 2;
                }
                encode_remaining_length(buf, remaining_length);
                encode_string(buf, topic);
                if *qos != QoS::AtMostOnce {
                    buf.put_u16(packet_id.unwrap_or(0));
                }
                if protocol_version.is_v5() {
                    properties.encode_into(buf);
                }
                buf.put_slice(payload);
            }
            Packet::PubAck {
                packet_id,
                reason_code,
                properties,
            } => encode_ack(buf, 0x40, *packet_id, *reason_code, properties),
            Packet::PubRec {
                packet_id,
                reason_code,
                properties,
            } => encode_ack(buf, 0x50, *packet_id, *reason_code, properties),
            Packet::PubRel {
                packet_id,
                reason_code,
                properties,
            } => encode_ack(buf, 0x62, *packet_id, *reason_code, properties),
            Packet::PubComp {
                packet_id,
                reason_code,
                properties,
            } => encode_ack(buf, 0x70, *packet_id, *reason_code, properties),
            Packet::PingReq => {
                buf.put_u8(0xC0);
                buf.put_u8(0);
            }
            Packet::PingResp => {
                buf.put_u8(0xD0);
                buf.put_u8(0);
            }
            Packet::Subscribe {
                packet_id,
                topics,
                properties,
                protocol_version,
            } => {
                buf.put_u8(0x82);
                let mut tail = BytesMut::new();
                tail.put_u16(*packet_id);
                if protocol_version.is_v5() {
                    properties.encode_into(&mut tail);
                }
                for request in topics {
                    encode_string(&mut tail, &request.topic_filter);
                    let option_byte = if protocol_version.is_v5() {
                        request.options.to_options_byte()
                    } else {
                        request.options.qos as u8
                    };
                    tail.put_u8(option_byte);
                }
                encode_remaining_length(buf, tail.len());
                buf.extend_from_slice(&tail);
            }
            Packet::Unsubscribe {
                packet_id,
                topics,
                properties,
                protocol_version,
            } => {
                buf.put_u8(0xA2);
                let mut tail = BytesMut::new();
                tail.put_u16(*packet_id);
                if protocol_version.is_v5() {
                    properties.encode_into(&mut tail);
                }
                for topic in topics {
                    encode_string(&mut tail, topic);
                }
                encode_remaining_length(buf, tail.len());
                buf.extend_from_slice(&tail);
            }
            Packet::Disconnect {
                reason_code,
                properties,
                protocol_version,
            } => {
                buf.put_u8(0xE0);
                if protocol_version.is_v5() {
                    let mut tail = BytesMut::new();
                    tail.put_u8(*reason_code);
                    properties.encode_into(&mut tail);
                    encode_remaining_length(buf, tail.len());
                    buf.extend_from_slice(&tail);
                } else {
                    buf.put_u8(0);
                }
            }
            Packet::Auth {
                reason_code,
                properties,
            } => {
                buf.put_u8(0xF0);
                let mut tail = BytesMut::new();
                tail.put_u8(*reason_code);
                properties.encode_into(&mut tail);
                encode_remaining_length(buf, tail.len());
                buf.extend_from_slice(&tail);
            }
            Packet::Connect {
                protocol_version,
                keep_alive,
                client_id,
                clean_start,
                username,
                password,
                will,
                properties,
            } => {
                buf.put_u8(0x10);
                let mut tail = BytesMut::new();
                encode_string(&mut tail, "MQTT");
                tail.put_u8(protocol_version.level());

                let mut flags = 0x00u8;
                if *clean_start {
                    flags |= 0x02;
                }
                if let Some(will) = will {
                    flags |= 0x04;
                    flags |= (will.qos as u8) << 3;
                    if will.retain {
                        flags |= 0x20;
                    }
                }
                if username.is_some() {
                    flags |= 0x80;
                }
                if password.is_some() {
                    flags |= 0x40;
                }
                tail.put_u8(flags);
                tail.put_u16(*keep_alive);

                if protocol_version.is_v5() {
                    properties.encode_into(&mut tail);
                }

                encode_string(&mut tail, client_id);
                if let Some(will) = will {
                    if protocol_version.is_v5() {
                        will.properties.encode_into(&mut tail);
                    }
                    encode_string(&mut tail, &String::from_utf8_lossy(&will.topic));
                    encode_bytes(&mut tail, &will.message);
                }
                if let Some(u) = username {
                    encode_string(&mut tail, u);
                }
                if let Some(p) = password {
                    encode_bytes(&mut tail, p.as_bytes());
                }

                encode_remaining_length(buf, tail.len());
                buf.extend_from_slice(&tail);
            }
        }
    }
}

/// Encode a PUBACK-family packet. The 2-byte form (Packet Identifier
/// only) is valid in both versions and is used whenever the Reason
/// Code is 0x00 and there are no properties; otherwise the MQTT 5.0
/// long form (Reason Code + Properties) is emitted.
fn encode_ack(
    buf: &mut BytesMut,
    packet_type_byte: u8,
    packet_id: u16,
    reason_code: u8,
    properties: &AckProperties,
) {
    buf.put_u8(packet_type_byte);
    if reason_code == 0 && properties.is_empty() {
        buf.put_u8(2);
        buf.put_u16(packet_id);
    } else {
        let mut tail = BytesMut::new();
        tail.put_u16(packet_id);
        tail.put_u8(reason_code);
        properties.encode_into(&mut tail);
        encode_remaining_length(buf, tail.len());
        buf.extend_from_slice(&tail);
    }
}

/// Declared remaining length of the first frame in `buf`, if its fixed
/// header is complete. Returns `usize::MAX` for an invalid variable-length
/// encoding so callers treating it as oversized reject the frame.
pub(crate) fn has_complete_frame(buf: &[u8]) -> bool {
    if buf.len() < 2 {
        return false;
    }
    match decode_remaining_length(&buf[1..]) {
        Ok((Some(remaining), header_len)) => buf.len() >= 1 + header_len + remaining,
        Ok((None, _)) => false,
        Err(_) => true,
    }
}

pub(crate) fn frame_remaining_length(buf: &[u8]) -> Option<usize> {
    if buf.len() < 2 {
        return None;
    }
    match decode_remaining_length(&buf[1..]) {
        Ok((remaining, _)) => remaining,
        Err(_) => Some(usize::MAX),
    }
}

fn encode_remaining_length(buf: &mut BytesMut, mut length: usize) {
    loop {
        let mut byte = (length % 128) as u8;
        length /= 128;
        if length > 0 {
            byte |= 0x80;
        }
        buf.put_u8(byte);
        if length == 0 {
            break;
        }
    }
}

fn decode_remaining_length(mut buf: &[u8]) -> Result<(Option<usize>, usize), MqttError> {
    let mut multiplier = 1;
    let mut value = 0;
    let mut byte_count = 0;

    while buf.has_remaining() && byte_count < 4 {
        let byte = buf.get_u8();
        byte_count += 1;
        value += (byte & 0x7F) as usize * multiplier;

        if byte & 0x80 == 0 {
            return Ok((Some(value), byte_count));
        }

        multiplier *= 128;
    }

    if byte_count < 4 {
        Ok((None, byte_count))
    } else {
        Err(MqttError::MalformedPacket)
    }
}

fn encode_string(buf: &mut BytesMut, s: &str) {
    buf.put_u16(s.len() as u16);
    buf.put_slice(s.as_bytes());
}

fn encode_bytes(buf: &mut BytesMut, b: &[u8]) {
    buf.put_u16(b.len() as u16);
    buf.put_slice(b);
}

fn decode_bytes(buf: &mut BytesMut) -> Result<Bytes, MqttError> {
    if buf.len() < 2 {
        return Err(MqttError::MalformedPacket);
    }
    let len = buf.get_u16() as usize;
    if buf.len() < len {
        return Err(MqttError::MalformedPacket);
    }
    Ok(buf.copy_to_bytes(len))
}

fn decode_string(buf: &mut BytesMut) -> Result<String, MqttError> {
    if buf.len() < 2 {
        return Err(MqttError::MalformedPacket);
    }
    let len = buf.get_u16() as usize;
    if buf.len() < len {
        return Err(MqttError::MalformedPacket);
    }
    let value = std::str::from_utf8(&buf[..len])
        .map(str::to_owned)
        .map_err(|_| MqttError::MalformedPacket)?;
    buf.advance(len);
    Ok(value)
}

/// Decode an MQTT 5.0 UTF-8 string (spec 1.5.4 validation applied).
fn decode_string_v5(buf: &mut BytesMut) -> Result<String, MqttError> {
    let value = decode_string(buf)?;
    validate_utf8_string(&value)?;
    Ok(value)
}

/// Validate topic name per MQTT spec: 1-32767 bytes, no wildcards.
/// (Serengeti additionally rejects empty levels `//`, preserving the
/// long-standing broker behaviour.)
pub fn validate_topic_name(topic: &str) -> Result<(), MqttError> {
    if topic.is_empty() || topic.len() > 32767 {
        return Err(MqttError::MalformedPacket);
    }
    if topic.contains('+') || topic.contains('#') {
        return Err(MqttError::MalformedPacket);
    }
    if topic.contains("//") {
        return Err(MqttError::MalformedPacket);
    }
    Ok(())
}

/// Validate an MQTT topic name given as raw bytes: 1-32767 bytes and no
/// wildcard or empty-level characters.
pub fn validate_topic_name_bytes(topic: &[u8]) -> Result<(), MqttError> {
    if topic.is_empty() || topic.len() > 32767 {
        return Err(MqttError::MalformedPacket);
    }
    if topic.iter().any(|&b| b == b'+' || b == b'#') {
        return Err(MqttError::MalformedPacket);
    }
    let mut i = 0;
    while i + 1 < topic.len() {
        if topic[i] == b'/' && topic[i + 1] == b'/' {
            return Err(MqttError::MalformedPacket);
        }
        i += 1;
    }
    Ok(())
}

/// Validate topic filter per MQTT spec: 1-32767 bytes, `+` occupies a
/// whole level, `#` is the final level and occupies its own level.
pub fn validate_topic_filter(topic: &str) -> Result<(), MqttError> {
    if topic.is_empty() || topic.len() > 32767 {
        return Err(MqttError::MalformedPacket);
    }

    let bytes = topic.as_bytes();

    if bytes.contains(&b'+') && bytes.contains(&b'#') {
        // Covered by the structural checks below; kept for parity with
        // the original validator's intent.
        if let Some(pos) = bytes.iter().position(|&b| b == b'#')
            && (pos < bytes.len() - 1 || bytes.contains(&b'+'))
            && !(pos == bytes.len() - 1 && bytes[pos - 1] == b'/')
            && pos > 0
        {
            // Fall through to the '#' check which reports precisely.
        }
    }

    if bytes.contains(&b'#')
        && let Some(pos) = bytes.iter().position(|&b| b == b'#')
    {
        if pos != bytes.len() - 1 || (pos > 0 && bytes[pos - 1] != b'/') {
            return Err(MqttError::MalformedPacket);
        }
        if bytes.len() > 1 && bytes[..pos].contains(&b'#') {
            return Err(MqttError::MalformedPacket);
        }
    }

    // '+' must occupy an entire level [MQTT-4.7.1-3].
    for level in topic.split('/') {
        if level.contains('+') && level != "+" {
            return Err(MqttError::MalformedPacket);
        }
        if level.contains('#') && level != "#" {
            return Err(MqttError::MalformedPacket);
        }
    }

    if topic.contains("//") {
        return Err(MqttError::MalformedPacket);
    }

    Ok(())
}

/// Legacy MQTT 3.1 client-ID check (1-23 chars). MQTT 5.0 ClientIDs
/// are UTF-8 strings up to 65,535 bytes and are validated by the
/// session layer against the version-specific rules instead.
pub fn validate_client_id(client_id: &str) -> bool {
    !client_id.is_empty() && client_id.len() <= 23
}

fn decode_connect(buf: &mut BytesMut) -> Result<Packet, MqttError> {
    if buf.len() < 2 {
        return Err(MqttError::MalformedPacket);
    }

    let protocol_len = buf.get_u16() as usize;
    if buf.len() < protocol_len {
        return Err(MqttError::MalformedPacket);
    }
    let protocol_name = &buf[..protocol_len];
    let is_legacy_mqi = protocol_name == b"MQIsdp";
    if protocol_name != b"MQTT" && !is_legacy_mqi {
        return Err(MqttError::InvalidProtocol(
            String::from_utf8_lossy(protocol_name).into_owned(),
        ));
    }
    buf.advance(protocol_len);

    if buf.len() < 4 {
        return Err(MqttError::MalformedPacket);
    }
    let protocol_level = buf.get_u8();

    let protocol_version = if is_legacy_mqi {
        // MQTT 3.1 (MQIsdp): treated as 3.1.1 for compatibility.
        ProtocolVersion::Mqtt311
    } else {
        match ProtocolVersion::from_level(protocol_level) {
            Some(version) => version,
            None => return Err(MqttError::UnsupportedProtocolVersion(protocol_level)),
        }
    };
    let is_v5 = protocol_version.is_v5();

    let connect_flags = buf.get_u8();
    // Reserved flag bit 0 MUST be 0 [MQTT-3.1.2-3].
    if connect_flags & 0x01 != 0 {
        return Err(MqttError::MalformedPacket);
    }
    let clean_start = (connect_flags & 0x02) != 0;
    let will_flag = (connect_flags & 0x04) != 0;
    let will_qos_bits = (connect_flags >> 3) & 0x03;
    if will_qos_bits == 3 {
        return Err(MqttError::MalformedPacket);
    }
    let will_qos = QoS::try_from(will_qos_bits).unwrap_or(QoS::AtMostOnce);
    let will_retain = (connect_flags & 0x20) != 0;
    let username_flag = (connect_flags & 0x80) != 0;
    let password_flag = (connect_flags & 0x40) != 0;
    if !will_flag && (will_qos_bits != 0 || will_retain) {
        return Err(MqttError::MalformedPacket);
    }
    if password_flag && !username_flag {
        return Err(MqttError::MalformedPacket);
    }

    let keep_alive = buf.get_u16();

    let properties = if is_v5 {
        ConnectProperties::parse(buf)?
    } else {
        ConnectProperties::default()
    };

    let client_id = if is_v5 {
        decode_string_v5(buf)?
    } else {
        decode_string(buf)?
    };

    debug!(
        "CONNECT: client_id='{}' (len={}), clean_start={}, version={:?}",
        client_id,
        client_id.len(),
        clean_start,
        protocol_version
    );

    // Legacy 3.1.x rule preserved at decode time; MQTT 5.0 ClientID
    // validity is a CONNACK-level decision (Reason 0x85) made by the
    // session layer.
    if !is_v5 && !clean_start && !validate_client_id(&client_id) {
        return Err(MqttError::MalformedPacket);
    }

    let will = if will_flag {
        let will_properties = if is_v5 {
            WillProperties::parse(buf)?
        } else {
            WillProperties::default()
        };
        let will_topic = if is_v5 {
            let topic = decode_string_v5(buf)?;
            validate_topic_name(&topic)?;
            Bytes::copy_from_slice(topic.as_bytes())
        } else {
            let topic_bytes = decode_bytes(buf)?;
            validate_topic_name_bytes(&topic_bytes)?;
            topic_bytes
        };
        let will_message = decode_bytes(buf)?;
        Some(WillMessage {
            topic: will_topic,
            message: will_message,
            qos: will_qos,
            retain: will_retain,
            properties: will_properties,
        })
    } else {
        None
    };

    let username = if username_flag {
        Some(if is_v5 {
            decode_string_v5(buf)?
        } else {
            decode_string(buf)?
        })
    } else {
        None
    };

    let password = if password_flag {
        if is_v5 {
            // Binary Data in 5.0; credentials are compared textually.
            Some(String::from_utf8_lossy(&decode_bytes(buf)?).into_owned())
        } else {
            Some(decode_string(buf)?)
        }
    } else {
        None
    };

    Ok(Packet::Connect {
        protocol_version,
        keep_alive,
        client_id,
        clean_start,
        username,
        password,
        will,
        properties,
    })
}

fn decode_connack(buf: &mut BytesMut, version: ProtocolVersion) -> Result<Packet, MqttError> {
    if buf.len() < 2 {
        return Err(MqttError::MalformedPacket);
    }
    let flags = buf.get_u8();
    if flags & 0xFE != 0 {
        // Only Session Present (bit 0) is defined [MQTT-3.2.2-1].
        return Err(MqttError::MalformedPacket);
    }
    let reason_code = buf.get_u8();
    let properties = if version.is_v5() && !buf.is_empty() {
        ConnackProperties::parse(buf)?
    } else {
        ConnackProperties::default()
    };

    Ok(Packet::ConnAck {
        session_present: (flags & 0x01) != 0,
        reason_code,
        protocol_version: version,
        properties,
    })
}

fn decode_publish(
    buf: &mut BytesMut,
    flags: u8,
    version: ProtocolVersion,
) -> Result<Packet, MqttError> {
    let is_v5 = version.is_v5();
    let dup = (flags & 0x08) != 0;
    let qos = QoS::try_from((flags >> 1) & 0x03)?;
    let retain = (flags & 0x01) != 0;

    if buf.len() < 2 {
        return Err(MqttError::MalformedPacket);
    }
    let topic_len = u16::from_be_bytes([buf[0], buf[1]]) as usize;
    if buf.len() < 2 + topic_len {
        return Err(MqttError::MalformedPacket);
    }
    let topic_raw: Bytes = buf.copy_to_bytes(2 + topic_len).slice(2..);
    let packet_id = if qos != QoS::AtMostOnce {
        if buf.len() < 2 {
            return Err(MqttError::MalformedPacket);
        }
        Some(buf.get_u16())
    } else {
        None
    };

    let properties = if is_v5 {
        PublishProperties::parse(buf)?
    } else {
        PublishProperties::default()
    };

    // A Topic Alias replaces the Topic Name (which is then empty).
    // Without an alias the topic name must be a valid topic name.
    if properties.topic_alias.is_some() {
        if !topic_raw.is_empty() {
            validate_topic_name_bytes(&topic_raw)?;
        }
        if is_v5 && topic_raw.is_empty() && properties.topic_alias.is_none() {
            return Err(MqttError::MalformedPacket);
        }
    } else {
        validate_topic_name_bytes(&topic_raw)?;
    }

    let topic: Arc<str> = std::str::from_utf8(&topic_raw)
        .map(Arc::from)
        .map_err(|_| MqttError::MalformedPacket)?;

    if is_v5 {
        validate_utf8_string(&topic)?;
    }

    let payload = buf.copy_to_bytes(buf.len());

    Ok(Packet::Publish {
        topic,
        qos,
        retain,
        dup,
        payload,
        packet_id,
        properties,
        protocol_version: version,
    })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[allow(clippy::enum_variant_names)]
enum AckKind {
    PubAck,
    PubRec,
    PubRel,
    PubComp,
}

fn decode_ack(
    buf: &mut BytesMut,
    version: ProtocolVersion,
    kind: AckKind,
) -> Result<Packet, MqttError> {
    if buf.len() < 2 {
        return Err(MqttError::MalformedPacket);
    }
    let packet_id = buf.get_u16();
    let (reason_code, properties) = if version.is_v5() && !buf.is_empty() {
        let reason_code = buf.get_u8();
        let properties = if buf.is_empty() {
            AckProperties::default()
        } else {
            AckProperties::parse(buf)?
        };
        (reason_code, properties)
    } else {
        (0, AckProperties::default())
    };

    Ok(match kind {
        AckKind::PubAck => Packet::PubAck {
            packet_id,
            reason_code,
            properties,
        },
        AckKind::PubRec => Packet::PubRec {
            packet_id,
            reason_code,
            properties,
        },
        AckKind::PubRel => Packet::PubRel {
            packet_id,
            reason_code,
            properties,
        },
        AckKind::PubComp => Packet::PubComp {
            packet_id,
            reason_code,
            properties,
        },
    })
}

fn decode_subscribe(buf: &mut BytesMut, version: ProtocolVersion) -> Result<Packet, MqttError> {
    if buf.len() < 2 {
        return Err(MqttError::MalformedPacket);
    }
    let packet_id = buf.get_u16();
    let properties = if version.is_v5() {
        SubscribeProperties::parse(buf)?
    } else {
        SubscribeProperties::default()
    };
    let mut topics = Vec::new();

    while !buf.is_empty() {
        let topic = if version.is_v5() {
            decode_string_v5(buf)?
        } else {
            decode_string(buf)?
        };
        validate_topic_filter(&topic)?;

        if buf.is_empty() {
            return Err(MqttError::MalformedPacket);
        }
        let options_byte = buf.get_u8();
        let options = if version.is_v5() {
            let shared = topic.starts_with("$share/");
            SubscriptionOptions::from_options_byte(options_byte, shared)?
        } else {
            SubscriptionOptions {
                qos: QoS::try_from(options_byte)?,
                ..Default::default()
            }
        };
        topics.push(SubscriptionRequest {
            topic_filter: topic,
            options,
        });
    }

    if topics.is_empty() {
        return Err(MqttError::MalformedPacket);
    }

    Ok(Packet::Subscribe {
        packet_id,
        topics,
        properties,
        protocol_version: version,
    })
}

fn decode_suback(buf: &mut BytesMut, version: ProtocolVersion) -> Result<Packet, MqttError> {
    if buf.len() < 2 {
        return Err(MqttError::MalformedPacket);
    }
    let packet_id = buf.get_u16();
    let properties = if version.is_v5() {
        AckProperties::parse(buf)?
    } else {
        AckProperties::default()
    };
    let reason_codes: Vec<u8> = buf.iter().copied().collect();

    Ok(Packet::SubAck {
        packet_id,
        reason_codes,
        properties,
        protocol_version: version,
    })
}

fn decode_unsubscribe(buf: &mut BytesMut, version: ProtocolVersion) -> Result<Packet, MqttError> {
    if buf.len() < 2 {
        return Err(MqttError::MalformedPacket);
    }
    let packet_id = buf.get_u16();
    let properties = if version.is_v5() {
        UnsubscribeProperties::parse(buf)?
    } else {
        UnsubscribeProperties::default()
    };
    let mut topics = Vec::new();

    while !buf.is_empty() {
        let topic = if version.is_v5() {
            decode_string_v5(buf)?
        } else {
            decode_string(buf)?
        };
        validate_topic_filter(&topic)?;
        topics.push(topic);
    }

    if topics.is_empty() {
        return Err(MqttError::MalformedPacket);
    }

    Ok(Packet::Unsubscribe {
        packet_id,
        topics,
        properties,
        protocol_version: version,
    })
}

fn decode_unsuback(buf: &mut BytesMut, version: ProtocolVersion) -> Result<Packet, MqttError> {
    if buf.len() < 2 {
        return Err(MqttError::MalformedPacket);
    }
    let packet_id = buf.get_u16();
    let (reason_codes, properties) = if version.is_v5() {
        let properties = AckProperties::parse(buf)?;
        (buf.iter().copied().collect(), properties)
    } else {
        (Vec::new(), AckProperties::default())
    };

    Ok(Packet::UnsubAck {
        packet_id,
        reason_codes,
        properties,
        protocol_version: version,
    })
}

fn decode_disconnect(buf: &mut BytesMut, version: ProtocolVersion) -> Result<Packet, MqttError> {
    if !version.is_v5() {
        return Ok(Packet::Disconnect {
            reason_code: 0,
            properties: DisconnectProperties::default(),
            protocol_version: version,
        });
    }
    if buf.is_empty() {
        // Remaining Length 0: Reason Code and Properties take defaults.
        return Ok(Packet::Disconnect {
            reason_code: 0,
            properties: DisconnectProperties::default(),
            protocol_version: version,
        });
    }
    let reason_code = buf.get_u8();
    let properties = if buf.is_empty() {
        DisconnectProperties::default()
    } else {
        DisconnectProperties::parse(buf)?
    };
    Ok(Packet::Disconnect {
        reason_code,
        properties,
        protocol_version: version,
    })
}

fn decode_auth(buf: &mut BytesMut) -> Result<Packet, MqttError> {
    if buf.is_empty() {
        return Err(MqttError::MalformedPacket);
    }
    let reason_code = buf.get_u8();
    let properties = if buf.is_empty() {
        AuthProperties::default()
    } else {
        AuthProperties::parse(buf)?
    };
    Ok(Packet::Auth {
        reason_code,
        properties,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::properties::{PublishProperties, UserProperty};
    use crate::protocol::types::reason_code;

    fn roundtrip(packet: &Packet, version: Option<ProtocolVersion>) -> Packet {
        let mut buf = BytesMut::new();
        packet.encode(&mut buf);
        Packet::decode_with_version(&mut buf, version)
            .unwrap()
            .unwrap()
            .into_owned_packet()
    }

    // Small helper so tests can compare decoded variants comfortably.
    trait IntoOwnedPacket {
        fn into_owned_packet(self) -> Packet;
    }
    impl IntoOwnedPacket for Packet {
        fn into_owned_packet(self) -> Packet {
            self
        }
    }

    #[test]
    fn test_single_byte_length() {
        let buf = &[0x00];
        assert_eq!(decode_remaining_length(buf).unwrap(), (Some(0), 1));
        let buf = &[0x7F];
        assert_eq!(decode_remaining_length(buf).unwrap(), (Some(127), 1));
    }

    #[test]
    fn test_two_byte_length() {
        let buf = &[0x80, 0x01];
        assert_eq!(decode_remaining_length(buf).unwrap(), (Some(128), 2));
        let buf = &[0xFF, 0x7F];
        assert_eq!(decode_remaining_length(buf).unwrap(), (Some(16383), 2));
    }

    #[test]
    fn test_three_byte_length() {
        let buf = &[0x80, 0x80, 0x01];
        assert_eq!(decode_remaining_length(buf).unwrap(), (Some(16384), 3));
        let buf = &[0xFF, 0xFF, 0x7F];
        assert_eq!(decode_remaining_length(buf).unwrap(), (Some(2097151), 3));
    }

    #[test]
    fn test_four_byte_length() {
        let buf = &[0x80, 0x80, 0x80, 0x01];
        assert_eq!(decode_remaining_length(buf).unwrap(), (Some(2097152), 4));
        let buf = &[0xFF, 0xFF, 0xFF, 0x7F];
        assert_eq!(decode_remaining_length(buf).unwrap(), (Some(268435455), 4));
    }

    #[test]
    fn test_incomplete_buffer() {
        let buf = &[0x80];
        assert_eq!(decode_remaining_length(buf).unwrap(), (None, 1));
        let buf = &[0x80, 0x80];
        assert_eq!(decode_remaining_length(buf).unwrap(), (None, 2));
    }

    #[test]
    fn test_malformed_packet() {
        let buf = &[0x80, 0x80, 0x80, 0x80];
        assert!(decode_remaining_length(buf).is_err());
    }

    #[test]
    fn test_encode_connack_v311() {
        let packet = Packet::connack(true, 0, ProtocolVersion::Mqtt311);
        let mut buf = BytesMut::new();
        packet.encode(&mut buf);
        assert_eq!(&buf[..], &[0x20, 2, 1, 0]);
    }

    #[test]
    fn test_encode_connack_v5() {
        let packet = Packet::connack(false, reason_code::SUCCESS, ProtocolVersion::Mqtt5);
        let mut buf = BytesMut::new();
        packet.encode(&mut buf);
        // flags + reason + properties length (0)
        assert_eq!(&buf[..], &[0x20, 3, 0, 0, 0]);

        let decoded = roundtrip(&packet, Some(ProtocolVersion::Mqtt5));
        assert!(matches!(decoded, Packet::ConnAck { reason_code: 0, .. }));
    }

    #[test]
    fn test_encode_pingreq_pingresp() {
        let mut buf = BytesMut::new();
        Packet::PingReq.encode(&mut buf);
        assert_eq!(&buf[..], &[0xC0, 0x00]);
        let mut buf = BytesMut::new();
        Packet::PingResp.encode(&mut buf);
        assert_eq!(&buf[..], &[0xD0, 0x00]);
    }

    #[test]
    fn test_encode_disconnect_v311_and_v5() {
        let mut buf = BytesMut::new();
        Packet::disconnect(ProtocolVersion::Mqtt311).encode(&mut buf);
        assert_eq!(&buf[..], &[0xE0, 0x00]);

        let mut buf = BytesMut::new();
        Packet::Disconnect {
            reason_code: reason_code::PROTOCOL_ERROR,
            properties: DisconnectProperties {
                reason_string: Some("bad".into()),
                ..Default::default()
            },
            protocol_version: ProtocolVersion::Mqtt5,
        }
        .encode(&mut buf);
        assert_eq!(buf[0], 0xE0);
        let decoded = Packet::decode_with_version(&mut buf, Some(ProtocolVersion::Mqtt5))
            .unwrap()
            .unwrap();
        match decoded {
            Packet::Disconnect {
                reason_code: rc,
                properties,
                ..
            } => {
                assert_eq!(rc, reason_code::PROTOCOL_ERROR);
                assert_eq!(properties.reason_string.as_deref(), Some("bad"));
            }
            other => panic!("expected Disconnect, got {other:?}"),
        }
    }

    #[test]
    fn test_encode_publish_qos_levels() {
        for (qos, pid) in [
            (QoS::AtMostOnce, None),
            (QoS::AtLeastOnce, Some(42)),
            (QoS::ExactlyOnce, Some(123)),
        ] {
            let packet = Packet::publish(
                Arc::from("test/topic"),
                qos,
                false,
                Bytes::from("payload"),
                pid,
            );
            let mut buf = BytesMut::new();
            packet.encode(&mut buf);
            assert_eq!((buf[0] & 0x06) >> 1, qos as u8);
            let decoded = Packet::decode(&mut buf).unwrap().unwrap();
            assert!(matches!(decoded, Packet::Publish { qos: q, .. } if q == qos));
        }
        let packet = Packet::publish(
            Arc::from("test/topic"),
            QoS::AtMostOnce,
            true,
            Bytes::from("payload"),
            None,
        );
        let mut buf = BytesMut::new();
        packet.encode(&mut buf);
        assert_eq!(buf[0] & 0x01, 1);
    }

    #[test]
    fn test_encode_puback_short_and_long_forms() {
        let packet = Packet::puback(123);
        let mut buf = BytesMut::new();
        packet.encode(&mut buf);
        assert_eq!(&buf[..], &[0x40, 2, 0, 123]);

        // Non-zero reason code forces the MQTT 5.0 long form.
        let packet = Packet::PubAck {
            packet_id: 7,
            reason_code: reason_code::QUOTA_EXCEEDED,
            properties: AckProperties {
                reason_string: Some("slow down".into()),
                ..Default::default()
            },
        };
        let decoded = roundtrip(&packet, Some(ProtocolVersion::Mqtt5));
        match decoded {
            Packet::PubAck {
                packet_id,
                reason_code: rc,
                properties,
            } => {
                assert_eq!(packet_id, 7);
                assert_eq!(rc, reason_code::QUOTA_EXCEEDED);
                assert_eq!(properties.reason_string.as_deref(), Some("slow down"));
            }
            other => panic!("expected PubAck, got {other:?}"),
        }

        // Short form decodes under v5 with default reason 0.
        let mut buf = BytesMut::from(&[0x40, 0x02, 0x01, 0x23][..]);
        let decoded = Packet::decode_with_version(&mut buf, Some(ProtocolVersion::Mqtt5))
            .unwrap()
            .unwrap();
        assert!(matches!(
            decoded,
            Packet::PubAck {
                packet_id: 291,
                reason_code: 0,
                ..
            }
        ));
    }

    #[test]
    fn test_encode_decode_pubrec_pubrel_pubcomp() {
        for packet in [
            Packet::pubrec(456),
            Packet::pubrel(789),
            Packet::pubcomp(321),
        ] {
            let decoded = roundtrip(&packet, None);
            assert!(format!("{decoded:?}").contains("packet_id"));
        }
        let mut buf = BytesMut::new();
        Packet::pubrel(789).encode(&mut buf);
        assert_eq!(buf[0], 0x62);
        let mut buf = BytesMut::new();
        Packet::pubcomp(321).encode(&mut buf);
        assert_eq!(&buf[..], &[0x70, 2, 1, 65]);
    }

    #[test]
    fn test_encode_subscribe_v311_and_v5() {
        let topics = vec![
            SubscriptionRequest::new("topic1", QoS::AtMostOnce),
            SubscriptionRequest::new("topic2", QoS::AtLeastOnce),
        ];
        let packet = Packet::Subscribe {
            packet_id: 1,
            topics: topics.clone(),
            properties: SubscribeProperties::default(),
            protocol_version: ProtocolVersion::Mqtt311,
        };
        let decoded = roundtrip(&packet, None);
        assert!(matches!(decoded, Packet::Subscribe { packet_id: 1, .. }));

        let packet5 = Packet::Subscribe {
            packet_id: 9,
            topics: vec![SubscriptionRequest {
                topic_filter: "sensors/#".into(),
                options: SubscriptionOptions {
                    qos: QoS::ExactlyOnce,
                    no_local: true,
                    retain_as_published: true,
                    retain_handling: crate::protocol::types::RetainHandling::NeverSend,
                    subscription_identifier: None,
                },
            }],
            properties: SubscribeProperties {
                subscription_identifier: Some(42),
                ..Default::default()
            },
            protocol_version: ProtocolVersion::Mqtt5,
        };
        let decoded = roundtrip(&packet5, Some(ProtocolVersion::Mqtt5));
        match decoded {
            Packet::Subscribe {
                packet_id,
                topics,
                properties,
                ..
            } => {
                assert_eq!(packet_id, 9);
                assert_eq!(properties.subscription_identifier, Some(42));
                assert_eq!(topics.len(), 1);
                assert!(topics[0].options.no_local);
                assert!(topics[0].options.retain_as_published);
                assert_eq!(
                    topics[0].options.retain_handling,
                    crate::protocol::types::RetainHandling::NeverSend
                );
            }
            other => panic!("expected Subscribe, got {other:?}"),
        }
    }

    #[test]
    fn test_encode_suback_unsubscribe_unsuback() {
        let packet = Packet::SubAck {
            packet_id: 1,
            reason_codes: vec![0, 1, 2],
            properties: AckProperties::default(),
            protocol_version: ProtocolVersion::Mqtt311,
        };
        let decoded = roundtrip(&packet, None);
        assert!(matches!(decoded, Packet::SubAck { packet_id: 1, .. }));

        let packet5 = Packet::SubAck {
            packet_id: 1,
            reason_codes: vec![reason_code::GRANTED_QOS_1, reason_code::NOT_AUTHORIZED],
            properties: AckProperties::default(),
            protocol_version: ProtocolVersion::Mqtt5,
        };
        match roundtrip(&packet5, Some(ProtocolVersion::Mqtt5)) {
            Packet::SubAck { reason_codes, .. } => {
                assert_eq!(reason_codes, vec![1, 135])
            }
            other => panic!("expected SubAck, got {other:?}"),
        }

        let packet = Packet::Unsubscribe {
            packet_id: 1,
            topics: vec!["topic1".into(), "topic2".into()],
            properties: UnsubscribeProperties::default(),
            protocol_version: ProtocolVersion::Mqtt311,
        };
        assert!(matches!(
            roundtrip(&packet, None),
            Packet::Unsubscribe { packet_id: 1, .. }
        ));

        let packet5 = Packet::UnsubAck {
            packet_id: 3,
            reason_codes: vec![0, reason_code::NO_SUBSCRIPTION_EXISTED],
            properties: AckProperties::default(),
            protocol_version: ProtocolVersion::Mqtt5,
        };
        match roundtrip(&packet5, Some(ProtocolVersion::Mqtt5)) {
            Packet::UnsubAck { reason_codes, .. } => assert_eq!(reason_codes, vec![0, 0x11]),
            other => panic!("expected UnsubAck, got {other:?}"),
        }

        let mut buf = BytesMut::new();
        Packet::UnsubAck {
            packet_id: 1,
            reason_codes: vec![],
            properties: AckProperties::default(),
            protocol_version: ProtocolVersion::Mqtt311,
        }
        .encode(&mut buf);
        assert_eq!(&buf[..], &[0xB0, 2, 0, 1]);
    }

    #[test]
    fn test_decode_ping_and_disconnect_v311() {
        let mut buf = BytesMut::from(&[0xC0, 0x00][..]);
        assert!(matches!(
            Packet::decode(&mut buf).unwrap(),
            Some(Packet::PingReq)
        ));
        let mut buf = BytesMut::from(&[0xD0, 0x00][..]);
        assert!(matches!(
            Packet::decode(&mut buf).unwrap(),
            Some(Packet::PingResp)
        ));
        let mut buf = BytesMut::from(&[0xE0, 0x00][..]);
        assert!(matches!(
            Packet::decode(&mut buf).unwrap(),
            Some(Packet::Disconnect { .. })
        ));
    }

    #[test]
    fn test_decode_connack_v311() {
        let mut buf = BytesMut::from(&[0x20, 0x02, 0x01, 0x00][..]);
        let packet = Packet::decode(&mut buf).unwrap();
        if let Some(Packet::ConnAck {
            session_present,
            reason_code: rc,
            ..
        }) = packet
        {
            assert!(session_present);
            assert_eq!(rc, 0);
        } else {
            panic!("Expected ConnAck packet");
        }
    }

    #[test]
    fn test_decode_insufficient_bytes() {
        let mut buf = BytesMut::from(&[0xC0][..]);
        assert!(Packet::decode(&mut buf).unwrap().is_none());
    }

    #[test]
    fn test_decode_invalid_packet_type() {
        let mut buf = BytesMut::from(&[0x05, 0x00][..]);
        assert!(Packet::decode(&mut buf).is_err());
    }

    #[test]
    fn test_decode_reserved_flags_rejected() {
        // PINGREQ with non-zero reserved flags.
        let mut buf = BytesMut::from(&[0xC1, 0x00][..]);
        assert!(matches!(
            Packet::decode(&mut buf),
            Err(MqttError::MalformedPacket)
        ));
        // SUBSCRIBE without the mandatory 0010 flags.
        let mut buf = BytesMut::from(&[0x80, 0x02, 0x00, 0x01][..]);
        assert!(matches!(
            Packet::decode(&mut buf),
            Err(MqttError::MalformedPacket)
        ));
    }

    #[test]
    fn test_validate_topic_name_valid() {
        assert!(validate_topic_name("test/topic").is_ok());
        assert!(validate_topic_name("a").is_ok());
        assert!(validate_topic_name("sensor/temperature/value").is_ok());
    }

    #[test]
    fn test_validate_topic_name_invalid_empty() {
        assert!(validate_topic_name("").is_err());
    }

    #[test]
    fn test_validate_topic_name_invalid_wildcard() {
        assert!(validate_topic_name("test/+").is_err());
        assert!(validate_topic_name("test/#").is_err());
        assert!(validate_topic_name("test/+/foo").is_err());
    }

    #[test]
    fn test_validate_topic_name_invalid_double_slash() {
        assert!(validate_topic_name("test//topic").is_err());
    }

    #[test]
    fn test_validate_topic_name_too_long() {
        let long_topic = "a".repeat(32768);
        assert!(validate_topic_name(&long_topic).is_err());
    }

    #[test]
    fn test_validate_topic_filter_valid() {
        assert!(validate_topic_filter("test/#").is_ok());
        assert!(validate_topic_filter("test/+").is_ok());
        assert!(validate_topic_filter("test/+/temperature").is_ok());
        assert!(validate_topic_filter("test").is_ok());
        assert!(validate_topic_filter("#").is_ok());
        assert!(validate_topic_filter("+").is_ok());
        assert!(validate_topic_filter("$share/group/sensors/#").is_ok());
        assert!(validate_topic_filter("$SYS/#").is_ok());
    }

    #[test]
    fn test_validate_topic_filter_invalid_empty() {
        assert!(validate_topic_filter("").is_err());
    }

    #[test]
    fn test_validate_topic_filter_invalid_hash_not_last() {
        assert!(validate_topic_filter("test/#/foo").is_err());
    }

    #[test]
    fn test_validate_topic_filter_invalid_hash_without_slash() {
        assert!(validate_topic_filter("test#").is_err());
    }

    #[test]
    fn test_validate_topic_filter_invalid_double_hash() {
        assert!(validate_topic_filter("test/#/#").is_err());
    }

    #[test]
    fn test_validate_topic_filter_invalid_embedded_wildcards() {
        assert!(validate_topic_filter("test/a+b").is_err());
        assert!(validate_topic_filter("test/a#b").is_err());
    }

    #[test]
    fn test_validate_topic_filter_invalid_double_slash() {
        assert!(validate_topic_filter("test//topic").is_err());
    }

    #[test]
    fn test_validate_client_id_valid() {
        assert!(validate_client_id("a"));
        assert!(validate_client_id("test_client_123"));
    }

    #[test]
    fn test_validate_client_id_invalid_empty() {
        assert!(!validate_client_id(""));
    }

    #[test]
    fn test_validate_client_id_too_long() {
        assert!(!validate_client_id("a".repeat(24).as_str()));
    }

    #[test]
    fn test_decode_connect_empty_body_is_malformed_not_panic() {
        let mut buf = BytesMut::from(&[0x10, 0x00][..]);
        assert!(matches!(
            Packet::decode(&mut buf),
            Err(MqttError::MalformedPacket)
        ));
    }

    #[test]
    fn test_decode_connect_missing_client_id_is_malformed_not_panic() {
        let mut buf = BytesMut::from(
            &[
                0x10, 0x0A, 0x00, 0x04, b'M', b'Q', b'T', b'T', 0x04, 0x02, 0x00, 0x00,
            ][..],
        );
        assert!(matches!(
            Packet::decode(&mut buf),
            Err(MqttError::MalformedPacket)
        ));
    }

    #[test]
    fn test_decode_connect_truncated_variable_header_is_malformed() {
        let mut buf =
            BytesMut::from(&[0x10, 0x08, 0x00, 0x04, b'M', b'Q', b'T', b'T', 0x04, 0x02][..]);
        assert!(matches!(
            Packet::decode(&mut buf),
            Err(MqttError::MalformedPacket)
        ));
    }

    #[test]
    fn test_decode_string_short_buffer_is_malformed_not_panic() {
        assert!(matches!(
            decode_string(&mut BytesMut::new()),
            Err(MqttError::MalformedPacket)
        ));
    }

    #[test]
    fn test_decode_short_puback_body_is_malformed_not_panic() {
        let mut buf = BytesMut::from(&[0x40, 0x01, 0x00][..]);
        assert!(matches!(
            Packet::decode(&mut buf),
            Err(MqttError::MalformedPacket)
        ));
    }

    #[test]
    fn test_frame_remaining_length() {
        assert_eq!(frame_remaining_length(&[]), None);
        assert_eq!(frame_remaining_length(&[0x30]), None);
        assert_eq!(frame_remaining_length(&[0x30, 0x80]), None);
        assert_eq!(frame_remaining_length(&[0x30, 0x00]), Some(0));
        assert_eq!(frame_remaining_length(&[0x30, 0x7F, 0x00]), Some(127));
        assert_eq!(frame_remaining_length(&[0x30, 0x80, 0x01]), Some(128));
        assert_eq!(
            frame_remaining_length(&[0x30, 0x80, 0x80, 0x80, 0x80]),
            Some(usize::MAX)
        );
    }

    #[test]
    fn test_connect_encode_decode_roundtrip_v311() {
        let packet = Packet::Connect {
            protocol_version: ProtocolVersion::Mqtt311,
            keep_alive: 60,
            client_id: "p".to_string(),
            clean_start: true,
            username: None,
            password: None,
            will: None,
            properties: ConnectProperties::default(),
        };
        let mut buf = BytesMut::new();
        packet.encode(&mut buf);
        assert_eq!(&buf[2..4], &[0x00, 0x04]);
        assert_eq!(buf[1] as usize, buf.len() - 2);

        let decoded = Packet::decode(&mut buf).unwrap().unwrap();
        match decoded {
            Packet::Connect {
                keep_alive,
                client_id,
                clean_start,
                protocol_version,
                ..
            } => {
                assert_eq!(keep_alive, 60);
                assert_eq!(client_id, "p");
                assert!(clean_start);
                assert_eq!(protocol_version, ProtocolVersion::Mqtt311);
            }
            other => panic!("expected CONNECT, got {:?}", other),
        }
    }

    #[test]
    fn test_connect_v5_roundtrip_with_properties_and_will() {
        let packet = Packet::Connect {
            protocol_version: ProtocolVersion::Mqtt5,
            keep_alive: 30,
            client_id: "v5-client-with-a-fairly-long-identifier".to_string(),
            clean_start: false,
            username: Some("user".into()),
            password: Some("pass".into()),
            will: Some(WillMessage {
                topic: Bytes::from_static(b"will/topic"),
                message: Bytes::from_static(b"gone"),
                qos: QoS::AtLeastOnce,
                retain: true,
                properties: WillProperties {
                    will_delay_interval: Some(5),
                    payload_format_indicator: Some(1),
                    message_expiry_interval: Some(120),
                    content_type: Some("text/plain".into()),
                    response_topic: Some("will/response".into()),
                    correlation_data: Some(Bytes::from_static(b"cid")),
                    user_properties: vec![UserProperty::new("wk", "wv")],
                },
            }),
            properties: ConnectProperties {
                session_expiry_interval: Some(3600),
                receive_maximum: Some(32),
                maximum_packet_size: Some(65536),
                topic_alias_maximum: Some(8),
                request_response_information: Some(true),
                request_problem_information: Some(true),
                user_properties: vec![UserProperty::new("ck", "cv")],
                authentication_method: None,
                authentication_data: None,
            },
        };
        let mut buf = BytesMut::new();
        packet.encode(&mut buf);
        // Protocol Level byte is 5 (offset varies with the
        // Remaining Length encoding width; the round-trip below is
        // the authoritative check).
        assert!(buf.contains(&5u8));

        let decoded = Packet::decode(&mut buf).unwrap().unwrap();
        match decoded {
            Packet::Connect {
                protocol_version,
                client_id,
                clean_start,
                properties,
                will,
                ..
            } => {
                assert_eq!(protocol_version, ProtocolVersion::Mqtt5);
                assert_eq!(client_id, "v5-client-with-a-fairly-long-identifier");
                assert!(!clean_start);
                assert_eq!(properties.session_expiry_interval, Some(3600));
                assert_eq!(properties.receive_maximum, Some(32));
                assert_eq!(properties.maximum_packet_size, Some(65536));
                assert_eq!(properties.topic_alias_maximum, Some(8));
                assert_eq!(properties.user_properties.len(), 1);
                let will = will.expect("will present");
                assert_eq!(will.topic, Bytes::from_static(b"will/topic"));
                assert_eq!(will.properties.will_delay_interval, Some(5));
                assert_eq!(will.properties.content_type.as_deref(), Some("text/plain"));
                assert_eq!(
                    will.properties.correlation_data,
                    Some(Bytes::from_static(b"cid"))
                );
            }
            other => panic!("expected CONNECT, got {:?}", other),
        }
    }

    #[test]
    fn test_connect_unsupported_protocol_version() {
        // MQTT protocol name with level 6.
        let mut tail = BytesMut::new();
        encode_string(&mut tail, "MQTT");
        tail.put_u8(6);
        tail.put_u8(0x02);
        tail.put_u16(60);
        encode_string(&mut tail, "client");
        let mut buf = BytesMut::new();
        buf.put_u8(0x10);
        encode_remaining_length(&mut buf, tail.len());
        buf.extend_from_slice(&tail);
        assert!(matches!(
            Packet::decode(&mut buf),
            Err(MqttError::UnsupportedProtocolVersion(6))
        ));
    }

    #[test]
    fn test_publish_v5_properties_roundtrip() {
        let packet = Packet::Publish {
            topic: Arc::from("sensors/temp"),
            qos: QoS::AtLeastOnce,
            retain: false,
            dup: true,
            payload: Bytes::from_static(b"21.5"),
            packet_id: Some(9),
            properties: PublishProperties {
                payload_format_indicator: Some(1),
                message_expiry_interval: Some(90),
                content_type: Some("application/json".into()),
                response_topic: Some("reply/here".into()),
                correlation_data: Some(Bytes::from_static(b"xyz")),
                subscription_identifiers: vec![3],
                user_properties: vec![UserProperty::new("trace", "abc")],
                topic_alias: None,
            },
            protocol_version: ProtocolVersion::Mqtt5,
        };
        match roundtrip(&packet, Some(ProtocolVersion::Mqtt5)) {
            Packet::Publish {
                topic,
                dup,
                properties,
                payload,
                ..
            } => {
                assert_eq!(topic.as_ref(), "sensors/temp");
                assert!(dup);
                assert_eq!(payload, Bytes::from_static(b"21.5"));
                assert_eq!(properties.content_type.as_deref(), Some("application/json"));
                assert_eq!(properties.message_expiry_interval, Some(90));
                assert_eq!(properties.subscription_identifiers, vec![3]);
                assert_eq!(properties.user_properties.len(), 1);
            }
            other => panic!("expected Publish, got {other:?}"),
        }
    }

    #[test]
    fn test_publish_v5_topic_alias_empty_topic() {
        let packet = Packet::Publish {
            topic: Arc::from(""),
            qos: QoS::AtMostOnce,
            retain: false,
            dup: false,
            payload: Bytes::from_static(b"hi"),
            packet_id: None,
            properties: PublishProperties {
                topic_alias: Some(4),
                ..Default::default()
            },
            protocol_version: ProtocolVersion::Mqtt5,
        };
        match roundtrip(&packet, Some(ProtocolVersion::Mqtt5)) {
            Packet::Publish {
                topic, properties, ..
            } => {
                assert!(topic.is_empty());
                assert_eq!(properties.topic_alias, Some(4));
            }
            other => panic!("expected Publish, got {other:?}"),
        }
    }

    #[test]
    fn test_publish_v5_empty_topic_without_alias_is_malformed() {
        let mut tail = BytesMut::new();
        encode_string(&mut tail, "");
        tail.put_u8(0); // empty properties
        tail.put_slice(b"x");
        let mut buf = BytesMut::new();
        buf.put_u8(0x30);
        encode_remaining_length(&mut buf, tail.len());
        buf.extend_from_slice(&tail);
        assert!(Packet::decode_with_version(&mut buf, Some(ProtocolVersion::Mqtt5)).is_err());
    }

    #[test]
    fn test_auth_roundtrip_v5() {
        let packet = Packet::Auth {
            reason_code: reason_code::CONTINUE_AUTHENTICATION,
            properties: AuthProperties {
                authentication_method: Some("SCRAM-SHA-256".into()),
                authentication_data: Some(Bytes::from_static(b"data")),
                ..Default::default()
            },
        };
        match roundtrip(&packet, Some(ProtocolVersion::Mqtt5)) {
            Packet::Auth {
                reason_code: rc,
                properties,
            } => {
                assert_eq!(rc, reason_code::CONTINUE_AUTHENTICATION);
                assert_eq!(
                    properties.authentication_method.as_deref(),
                    Some("SCRAM-SHA-256")
                );
            }
            other => panic!("expected Auth, got {other:?}"),
        }
        // AUTH is not a 3.1.1 packet type.
        let mut buf = BytesMut::new();
        packet.encode(&mut buf);
        let mut buf2 = buf.clone();
        assert!(Packet::decode(&mut buf2).is_err());
    }

    #[test]
    fn test_pipelined_decode_only_consumes_one_frame() {
        // A v5 PUBACK long form followed by PINGREQ: decoding the PUBACK
        // must leave the PINGREQ intact (frame-bounded bodies).
        let mut buf = BytesMut::new();
        Packet::PubAck {
            packet_id: 5,
            reason_code: reason_code::QUOTA_EXCEEDED,
            properties: AckProperties::default(),
        }
        .encode(&mut buf);
        Packet::PingReq.encode(&mut buf);
        let first = Packet::decode_with_version(&mut buf, Some(ProtocolVersion::Mqtt5))
            .unwrap()
            .unwrap();
        assert!(matches!(first, Packet::PubAck { packet_id: 5, .. }));
        let second = Packet::decode_with_version(&mut buf, Some(ProtocolVersion::Mqtt5))
            .unwrap()
            .unwrap();
        assert!(matches!(second, Packet::PingReq));
        assert!(buf.is_empty());
    }
}
