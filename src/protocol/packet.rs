use bytes::{Buf, BufMut, Bytes, BytesMut};
use std::sync::Arc;

use crate::{error::MqttError, protocol::types::QoS};
use tracing::debug;

#[derive(Debug, Clone)]
pub struct WillMessage {
    pub topic: Bytes,
    pub message: Bytes,
    pub qos: QoS,
    pub retain: bool,
}

#[derive(Debug, Clone)]
pub enum Packet {
    Connect {
        keep_alive: u16,
        client_id: String,
        clean_session: bool,
        username: Option<String>,
        password: Option<String>,
        will: Option<WillMessage>,
    },
    ConnAck {
        session_present: bool,
        return_code: u8,
    },
    Publish {
        topic: Arc<str>,
        qos: QoS,
        retain: bool,
        payload: Bytes,
        packet_id: Option<u16>,
    },
    PubAck {
        packet_id: u16,
    },
    PubRec {
        packet_id: u16,
    },
    PubRel {
        packet_id: u16,
    },
    PubComp {
        packet_id: u16,
    },
    Subscribe {
        packet_id: u16,
        topics: Vec<(String, QoS)>,
    },
    SubAck {
        packet_id: u16,
        return_codes: BytesMut,
    },
    Unsubscribe {
        packet_id: u16,
        topics: Vec<String>,
    },
    UnsubAck {
        packet_id: u16,
    },
    PingReq,
    PingResp,
    Disconnect,
}

impl Packet {
    pub fn decode(buf: &mut BytesMut) -> Result<Option<Self>, MqttError> {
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

        buf.advance(1 + length_bytes);

        match packet_type {
            1 => decode_connect(buf, remaining_length).map(Some),
            2 => decode_connack(buf).map(Some),
            3 => decode_publish(buf, flags, remaining_length).map(Some),
            4 => decode_puback(buf).map(Some),
            5 => decode_pubrec(buf).map(Some),
            6 => decode_pubrel(buf, flags).map(Some),
            7 => decode_pubcomp(buf).map(Some),
            8 => decode_subscribe(buf, remaining_length).map(Some),
            9 => decode_suback(buf, remaining_length).map(Some),
            10 => decode_unsubscribe(buf, remaining_length).map(Some),
            11 => decode_unsuback(buf).map(Some),
            12 => Ok(Some(Packet::PingReq)),
            13 => Ok(Some(Packet::PingResp)),
            14 => Ok(Some(Packet::Disconnect)),
            _ => Err(MqttError::InvalidPacketType(packet_type)),
        }
    }

    pub fn encode(&self, buf: &mut BytesMut) {
        match self {
            Packet::ConnAck {
                session_present,
                return_code,
            } => {
                buf.put_u8(0x20); // CONNACK packet type
                buf.put_u8(2); // Remaining length
                buf.put_u8(if *session_present { 1 } else { 0 });
                buf.put_u8(*return_code);
            }
            Packet::SubAck {
                packet_id,
                return_codes,
            } => {
                buf.put_u8(0x90); // SUBACK packet type
                let remaining_length = 2 + return_codes.len();
                encode_remaining_length(buf, remaining_length);
                buf.put_u16(*packet_id);
                for code in return_codes {
                    buf.put_u8(*code);
                }
            }
            Packet::UnsubAck { packet_id } => {
                buf.put_u8(0xB0); // UNSUBACK packet type
                buf.put_u8(2); // Remaining length
                buf.put_u16(*packet_id);
            }
            Packet::Publish {
                topic,
                qos,
                retain,
                payload,
                packet_id,
            } => {
                // Reserve the whole frame up front so the many small
                // `put_*` calls below never re-check capacity or grow the
                // buffer mid-frame. A no-op when the (reused) buffer is
                // already large enough.
                buf.reserve(5 + 2 + topic.len() + payload.len() + 2);
                let mut first_byte = 0x30; // PUBLISH packet type
                if *retain {
                    first_byte |= 0x01;
                }
                first_byte |= (*qos as u8) << 1;

                buf.put_u8(first_byte);

                let mut remaining_length = 2 + topic.len() + payload.len();
                if *qos != QoS::AtMostOnce {
                    remaining_length += 2; // packet_id
                }

                encode_remaining_length(buf, remaining_length);
                encode_string(buf, topic);

                if *qos != QoS::AtMostOnce {
                    buf.put_u16(packet_id.unwrap_or(0));
                }

                buf.put_slice(payload);
            }
            Packet::PubAck { packet_id } => {
                buf.put_u8(0x40); // PUBACK packet type
                buf.put_u8(2); // Remaining length
                buf.put_u16(*packet_id);
            }
            Packet::PubRec { packet_id } => {
                buf.put_u8(0x50); // PUBREC packet type
                buf.put_u8(2); // Remaining length
                buf.put_u16(*packet_id);
            }
            Packet::PubRel { packet_id } => {
                buf.put_u8(0x62); // PUBREL packet type with QoS 1 flags
                buf.put_u8(2); // Remaining length
                buf.put_u16(*packet_id);
            }
            Packet::PubComp { packet_id } => {
                buf.put_u8(0x70); // PUBCOMP packet type
                buf.put_u8(2); // Remaining length
                buf.put_u16(*packet_id);
            }
            Packet::PingReq => {
                buf.put_u8(0xC0); // PINGREQ packet type
                buf.put_u8(0); // Remaining length
            }
            Packet::PingResp => {
                buf.put_u8(0xD0); // PINGRESP packet type
                buf.put_u8(0); // Remaining length
            }
            Packet::Subscribe { packet_id, topics } => {
                buf.put_u8(0x82); // SUBSCRIBE packet type with QoS 1 flags
                let mut remaining_length = 2; // packet_id
                for (topic, _) in topics {
                    remaining_length += 2 + topic.len() + 1; // topic_len + topic + qos
                }
                encode_remaining_length(buf, remaining_length);
                buf.put_u16(*packet_id);
                for (topic, qos) in topics {
                    encode_string(buf, topic);
                    buf.put_u8(*qos as u8);
                }
            }
            Packet::Unsubscribe { packet_id, topics } => {
                buf.put_u8(0xA2); // UNSUBSCRIBE packet type with QoS 1 flags
                let mut remaining_length = 2; // packet_id
                for topic in topics {
                    remaining_length += 2 + topic.len(); // topic_len + topic
                }
                encode_remaining_length(buf, remaining_length);
                buf.put_u16(*packet_id);
                for topic in topics {
                    encode_string(buf, topic);
                }
            }
            Packet::Disconnect => {
                buf.put_u8(0xE0); // DISCONNECT packet type
                buf.put_u8(0); // Remaining length
            }
            Packet::Connect {
                keep_alive,
                client_id,
                clean_session,
                username,
                password,
                will,
            } => {
                buf.put_u8(0x10); // CONNECT packet type
                let mut remaining_length = 10; // protocol name (6) + protocol level (1) + flags (1) + keep alive (2)
                remaining_length += 2 + client_id.len();
                if let Some(will) = will {
                    remaining_length += 2 + will.topic.len() + 2 + will.message.len();
                }
                if let Some(u) = &username {
                    remaining_length += 2 + u.len();
                }
                if let Some(p) = &password {
                    remaining_length += 2 + p.len();
                }

                encode_remaining_length(buf, remaining_length);

                encode_string(buf, "MQTT");
                buf.put_u8(0x04); // Protocol level 4

                let mut flags = 0x00;
                if *clean_session {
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
                buf.put_u8(flags);

                buf.put_u16(*keep_alive);
                encode_string(buf, client_id);

                if let Some(will) = will {
                    encode_bytes(buf, &will.topic);
                    buf.put_u16(will.message.len() as u16);
                    buf.put_slice(&will.message);
                }

                if let Some(u) = username {
                    encode_string(buf, u);
                }
                if let Some(p) = password {
                    encode_string(buf, p);
                }
            }
        }
    }
}

/// Declared remaining length of the first frame in `buf`, if its fixed
/// header is complete. Returns `usize::MAX` for an invalid variable-length
/// encoding so callers treating it as oversized reject the frame.
/// Lets callers enforce a per-frame size limit before decoding a body
/// that has already been fully buffered.
/// Whether `buf` already holds one complete frame. Lets the session loop
/// drain pipelined packets without re-entering `select!` (and recreating
/// its timer futures) for every packet. An invalid length encoding counts
/// as "complete" so the normal decode path produces the error.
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

/// Validate topic name per MQTT 3.1.1 spec
/// Topic name must be 1-32767 characters and cannot contain wildcards (+ or #)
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

/// Validate topic name per MQTT 3.1.1 spec (zero-copy version)
/// Topic name must be 1-32767 characters and cannot contain wildcards (+ or #)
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

/// Validate topic filter per MQTT 3.1 spec
/// Topic filter must be 1-32767 characters and can contain wildcards (+ or #)
pub fn validate_topic_filter(topic: &str) -> Result<(), MqttError> {
    if topic.is_empty() || topic.len() > 32767 {
        return Err(MqttError::MalformedPacket);
    }

    let bytes = topic.as_bytes();

    if bytes.contains(&b'+')
        && bytes.contains(&b'#')
        && let Some(pos) = bytes.iter().position(|&b| b == b'#')
        && (pos < bytes.len() - 1 || bytes.contains(&b'+'))
    {
        return Err(MqttError::MalformedPacket);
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

    if topic.contains("//") {
        return Err(MqttError::MalformedPacket);
    }

    Ok(())
}

/// Validate client ID per MQTT 3.1 spec
/// Client ID must be 1-23 characters
pub fn validate_client_id(client_id: &str) -> bool {
    !client_id.is_empty() && client_id.len() <= 23
}

fn decode_connect(buf: &mut BytesMut, _remaining_length: usize) -> Result<Packet, MqttError> {
    if buf.len() < 2 {
        return Err(MqttError::MalformedPacket);
    }

    let protocol_len = buf.get_u16() as usize;
    if buf.len() < protocol_len {
        return Err(MqttError::MalformedPacket);
    }
    let protocol_name = &buf[..protocol_len];
    if protocol_name != b"MQTT" && protocol_name != b"MQIsdp" {
        return Err(MqttError::InvalidProtocol(
            String::from_utf8_lossy(protocol_name).into_owned(),
        ));
    }
    buf.advance(protocol_len);

    // Protocol level (1) + connect flags (1) + keep alive (2).
    if buf.len() < 4 {
        return Err(MqttError::MalformedPacket);
    }

    let _protocol_level = buf.get_u8();

    let connect_flags = buf.get_u8();
    let clean_session = (connect_flags & 0x02) != 0;
    let will_flag = (connect_flags & 0x04) != 0;
    let will_qos = QoS::try_from((connect_flags >> 3) & 0x03).unwrap_or(QoS::AtMostOnce);
    let will_retain = (connect_flags & 0x20) != 0;
    let username_flag = (connect_flags & 0x80) != 0;
    let password_flag = (connect_flags & 0x40) != 0;

    let keep_alive = buf.get_u16();

    let client_id = decode_string(buf)?;

    debug!(
        "CONNECT: client_id='{}' (len={}), clean_session={}",
        client_id,
        client_id.len(),
        clean_session
    );

    if !clean_session && !validate_client_id(&client_id) {
        return Err(MqttError::MalformedPacket);
    }

    let will = if will_flag {
        let will_topic_bytes = decode_bytes(buf)?;

        validate_topic_name_bytes(&will_topic_bytes)?;

        if buf.len() < 2 {
            return Err(MqttError::MalformedPacket);
        }
        let will_message_len = buf.get_u16() as usize;
        if buf.len() < will_message_len {
            return Err(MqttError::MalformedPacket);
        }
        let will_message = buf.copy_to_bytes(will_message_len);
        Some(WillMessage {
            topic: will_topic_bytes,
            message: will_message,
            qos: will_qos,
            retain: will_retain,
        })
    } else {
        None
    };

    let username = if username_flag {
        Some(decode_string(buf)?)
    } else {
        None
    };

    let password = if password_flag {
        Some(decode_string(buf)?)
    } else {
        None
    };

    Ok(Packet::Connect {
        client_id,
        clean_session,
        keep_alive,
        username,
        password,
        will,
    })
}

fn decode_connack(buf: &mut BytesMut) -> Result<Packet, MqttError> {
    if buf.len() < 2 {
        return Err(MqttError::MalformedPacket);
    }

    let flags = buf.get_u8();
    let return_code = buf.get_u8();

    Ok(Packet::ConnAck {
        session_present: (flags & 0x01) != 0,
        return_code,
    })
}

fn decode_publish(
    buf: &mut BytesMut,
    flags: u8,
    remaining_length: usize,
) -> Result<Packet, MqttError> {
    let qos = QoS::try_from((flags >> 1) & 0x03)?;
    let retain = (flags & 0x01) != 0;

    // Read the topic in place: one allocation (the `Arc<str>` below)
    // instead of copying the topic into a temporary `Bytes` and then
    // again into the `Arc`.
    if buf.len() < 2 {
        return Err(MqttError::MalformedPacket);
    }
    let topic_len = u16::from_be_bytes([buf[0], buf[1]]) as usize;
    if buf.len() < 2 + topic_len {
        return Err(MqttError::MalformedPacket);
    }
    let topic_bytes = &buf[2..2 + topic_len];
    validate_topic_name_bytes(topic_bytes)?;
    let topic: Arc<str> = std::str::from_utf8(topic_bytes)
        .map(Arc::from)
        .map_err(|_| MqttError::MalformedPacket)?;
    buf.advance(2 + topic_len);

    let packet_id = if qos != QoS::AtMostOnce {
        if buf.len() < 2 {
            return Err(MqttError::MalformedPacket);
        }
        Some(buf.get_u16())
    } else {
        None
    };

    let header_len = 2 + topic.len() + if qos != QoS::AtMostOnce { 2 } else { 0 };
    let payload_len = remaining_length
        .checked_sub(header_len)
        .ok_or(MqttError::MalformedPacket)?;

    let payload = buf.copy_to_bytes(payload_len);

    Ok(Packet::Publish {
        topic,
        qos,
        retain,
        payload,
        packet_id,
    })
}

fn decode_puback(buf: &mut BytesMut) -> Result<Packet, MqttError> {
    if buf.len() < 2 {
        return Err(MqttError::MalformedPacket);
    }
    let packet_id = buf.get_u16();
    Ok(Packet::PubAck { packet_id })
}

fn decode_pubrec(buf: &mut BytesMut) -> Result<Packet, MqttError> {
    if buf.len() < 2 {
        return Err(MqttError::MalformedPacket);
    }
    let packet_id = buf.get_u16();
    Ok(Packet::PubRec { packet_id })
}

fn decode_pubrel(buf: &mut BytesMut, flags: u8) -> Result<Packet, MqttError> {
    let qos = (flags >> 1) & 0x03;
    if qos != 0x01 {
        return Err(MqttError::MalformedPacket);
    }
    if buf.len() < 2 {
        return Err(MqttError::MalformedPacket);
    }
    let packet_id = buf.get_u16();
    Ok(Packet::PubRel { packet_id })
}

fn decode_pubcomp(buf: &mut BytesMut) -> Result<Packet, MqttError> {
    if buf.len() < 2 {
        return Err(MqttError::MalformedPacket);
    }
    let packet_id = buf.get_u16();
    Ok(Packet::PubComp { packet_id })
}

fn decode_subscribe(buf: &mut BytesMut, remaining_length: usize) -> Result<Packet, MqttError> {
    if buf.len() < 2 {
        return Err(MqttError::MalformedPacket);
    }
    let packet_id = buf.get_u16();
    let mut topics = Vec::new();

    let mut bytes_read = 2;
    while bytes_read < remaining_length {
        let topic = decode_string(buf)?;

        validate_topic_filter(&topic)?;

        bytes_read += 2 + topic.len();

        if buf.is_empty() {
            return Err(MqttError::MalformedPacket);
        }
        let qos_byte = buf.get_u8();
        bytes_read += 1;

        let qos = QoS::try_from(qos_byte)?;
        topics.push((topic, qos));
    }

    Ok(Packet::Subscribe { packet_id, topics })
}

fn decode_suback(buf: &mut BytesMut, remaining_length: usize) -> Result<Packet, MqttError> {
    if buf.len() < 2 {
        return Err(MqttError::MalformedPacket);
    }
    let packet_id = buf.get_u16();
    let return_codes_len = remaining_length
        .checked_sub(2)
        .ok_or(MqttError::MalformedPacket)?;
    let return_codes_bytes = buf.copy_to_bytes(return_codes_len);
    let mut return_codes = BytesMut::new();
    return_codes.extend_from_slice(&return_codes_bytes);

    Ok(Packet::SubAck {
        packet_id,
        return_codes,
    })
}

fn decode_unsubscribe(buf: &mut BytesMut, remaining_length: usize) -> Result<Packet, MqttError> {
    if buf.len() < 2 {
        return Err(MqttError::MalformedPacket);
    }
    let packet_id = buf.get_u16();
    let mut topics = Vec::new();

    let mut bytes_read = 2;
    while bytes_read < remaining_length {
        let topic = decode_string(buf)?;

        validate_topic_filter(&topic)?;

        bytes_read += 2 + topic.len();
        topics.push(topic);
    }

    Ok(Packet::Unsubscribe { packet_id, topics })
}

fn decode_unsuback(buf: &mut BytesMut) -> Result<Packet, MqttError> {
    if buf.len() < 2 {
        return Err(MqttError::MalformedPacket);
    }
    let packet_id = buf.get_u16();
    Ok(Packet::UnsubAck { packet_id })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_single_byte_length() {
        // Remaining length = 0
        let buf = &[0x00];
        assert_eq!(decode_remaining_length(buf).unwrap(), (Some(0), 1));

        // Remaining length = 127 (max single byte)
        let buf = &[0x7F];
        assert_eq!(decode_remaining_length(buf).unwrap(), (Some(127), 1));
    }

    #[test]
    fn test_two_byte_length() {
        // Remaining length = 128
        // 128 = 0x80, 0x01 in variable byte integer
        let buf = &[0x80, 0x01];
        assert_eq!(decode_remaining_length(buf).unwrap(), (Some(128), 2));

        // Remaining length = 16383 (max two bytes)
        let buf = &[0xFF, 0x7F];
        assert_eq!(decode_remaining_length(buf).unwrap(), (Some(16383), 2));
    }

    #[test]
    fn test_three_byte_length() {
        // Remaining length = 16384
        let buf = &[0x80, 0x80, 0x01];
        assert_eq!(decode_remaining_length(buf).unwrap(), (Some(16384), 3));

        // Remaining length = 2097151 (max three bytes)
        let buf = &[0xFF, 0xFF, 0x7F];
        assert_eq!(decode_remaining_length(buf).unwrap(), (Some(2097151), 3));
    }

    #[test]
    fn test_four_byte_length() {
        // Remaining length = 2097152
        let buf = &[0x80, 0x80, 0x80, 0x01];
        assert_eq!(decode_remaining_length(buf).unwrap(), (Some(2097152), 4));

        // Remaining length = 268435455 (max four bytes - MQTT max)
        let buf = &[0xFF, 0xFF, 0xFF, 0x7F];
        assert_eq!(decode_remaining_length(buf).unwrap(), (Some(268435455), 4));
    }

    #[test]
    fn test_incomplete_buffer() {
        // Buffer has continuation bit but no next byte
        let buf = &[0x80];
        assert_eq!(decode_remaining_length(buf).unwrap(), (None, 1));

        // Two bytes but expecting more
        let buf = &[0x80, 0x80];
        assert_eq!(decode_remaining_length(buf).unwrap(), (None, 2));
    }

    #[test]
    fn test_malformed_packet() {
        // 5th byte would be needed (invalid - max is 4 bytes)
        let buf = &[0x80, 0x80, 0x80, 0x80];
        assert!(decode_remaining_length(buf).is_err());
    }

    #[test]
    fn test_encode_connack() {
        let packet = Packet::ConnAck {
            session_present: true,
            return_code: 0,
        };
        let mut buf = BytesMut::new();
        packet.encode(&mut buf);
        assert_eq!(buf[0], 0x20); // CONNACK packet type
        assert_eq!(buf[1], 2); // Remaining length
        assert_eq!(buf[2], 1); // Session present
        assert_eq!(buf[3], 0); // Return code
    }

    #[test]
    fn test_encode_pingreq() {
        let packet = Packet::PingReq;
        let mut buf = BytesMut::new();
        packet.encode(&mut buf);
        assert_eq!(buf[0], 0xC0); // PINGREQ packet type
        assert_eq!(buf[1], 0); // Remaining length
    }

    #[test]
    fn test_encode_pingresp() {
        let packet = Packet::PingResp;
        let mut buf = BytesMut::new();
        packet.encode(&mut buf);
        assert_eq!(buf[0], 0xD0); // PINGRESP packet type
        assert_eq!(buf[1], 0); // Remaining length
    }

    #[test]
    fn test_encode_disconnect() {
        let packet = Packet::Disconnect;
        let mut buf = BytesMut::new();
        packet.encode(&mut buf);
        assert_eq!(buf[0], 0xE0); // DISCONNECT packet type
        assert_eq!(buf[1], 0); // Remaining length
    }

    #[test]
    fn test_encode_publish_qos0() {
        let packet = Packet::Publish {
            topic: Arc::from("test/topic"),
            qos: QoS::AtMostOnce,
            retain: false,
            payload: Bytes::from("payload"),
            packet_id: None,
        };
        let mut buf = BytesMut::new();
        packet.encode(&mut buf);
        assert_eq!(buf[0], 0x30); // PUBLISH packet type, QoS 0
        assert!((buf[0] & 0x01) == 0); // Not retained
    }

    #[test]
    fn test_encode_publish_qos1() {
        let packet = Packet::Publish {
            topic: Arc::from("test/topic"),
            qos: QoS::AtLeastOnce,
            retain: false,
            payload: Bytes::from("payload"),
            packet_id: Some(42),
        };
        let mut buf = BytesMut::new();
        packet.encode(&mut buf);
        assert_eq!((buf[0] & 0x06) >> 1, 1); // QoS 1
    }

    #[test]
    fn test_encode_publish_qos2() {
        let packet = Packet::Publish {
            topic: Arc::from("test/topic"),
            qos: QoS::ExactlyOnce,
            retain: false,
            payload: Bytes::from("payload"),
            packet_id: Some(123),
        };
        let mut buf = BytesMut::new();
        packet.encode(&mut buf);
        assert_eq!((buf[0] & 0x06) >> 1, 2); // QoS 2
    }

    #[test]
    fn test_encode_publish_retain() {
        let packet = Packet::Publish {
            topic: Arc::from("test/topic"),
            qos: QoS::AtMostOnce,
            retain: true,
            payload: Bytes::from("payload"),
            packet_id: None,
        };
        let mut buf = BytesMut::new();
        packet.encode(&mut buf);
        assert_eq!(buf[0] & 0x01, 1); // Retain flag set
    }

    #[test]
    fn test_encode_puback() {
        let packet = Packet::PubAck { packet_id: 123 };
        let mut buf = BytesMut::new();
        packet.encode(&mut buf);
        assert_eq!(buf[0], 0x40); // PUBACK packet type
        assert_eq!(buf[1], 2); // Remaining length
        assert_eq!(buf[2..4], [0, 123]); // Packet ID
    }

    #[test]
    fn test_encode_pubrec() {
        let packet = Packet::PubRec { packet_id: 456 };
        let mut buf = BytesMut::new();
        packet.encode(&mut buf);
        assert_eq!(buf[0], 0x50); // PUBREC packet type
        assert_eq!(buf[1], 2); // Remaining length
        assert_eq!(buf[2..4], [1, 200]); // Packet ID
    }

    #[test]
    fn test_encode_pubrel() {
        let packet = Packet::PubRel { packet_id: 789 };
        let mut buf = BytesMut::new();
        packet.encode(&mut buf);
        assert_eq!(buf[0], 0x62); // PUBREL packet type with QoS 1 flags
        assert_eq!(buf[1], 2); // Remaining length
        assert_eq!(buf[2..4], [3, 21]); // Packet ID
    }

    #[test]
    fn test_encode_pubcomp() {
        let packet = Packet::PubComp { packet_id: 321 };
        let mut buf = BytesMut::new();
        packet.encode(&mut buf);
        assert_eq!(buf[0], 0x70); // PUBCOMP packet type
        assert_eq!(buf[1], 2); // Remaining length
        assert_eq!(buf[2..4], [1, 65]); // Packet ID
    }

    #[test]
    fn test_encode_subscribe() {
        let packet = Packet::Subscribe {
            packet_id: 1,
            topics: vec![
                ("topic1".to_string(), QoS::AtMostOnce),
                ("topic2".to_string(), QoS::AtLeastOnce),
            ],
        };
        let mut buf = BytesMut::new();
        packet.encode(&mut buf);
        assert_eq!(buf[0], 0x82); // SUBSCRIBE packet type
    }

    #[test]
    fn test_encode_suback() {
        let mut return_codes = BytesMut::new();
        return_codes.put_u8(0);
        return_codes.put_u8(1);
        return_codes.put_u8(2);

        let packet = Packet::SubAck {
            packet_id: 1,
            return_codes,
        };
        let mut buf = BytesMut::new();
        packet.encode(&mut buf);
        assert_eq!(buf[0], 0x90); // SUBACK packet type
    }

    #[test]
    fn test_encode_unsubscribe() {
        let packet = Packet::Unsubscribe {
            packet_id: 1,
            topics: vec!["topic1".to_string(), "topic2".to_string()],
        };
        let mut buf = BytesMut::new();
        packet.encode(&mut buf);
        assert_eq!(buf[0], 0xA2); // UNSUBSCRIBE packet type
    }

    #[test]
    fn test_encode_unsuback() {
        let packet = Packet::UnsubAck { packet_id: 1 };
        let mut buf = BytesMut::new();
        packet.encode(&mut buf);
        assert_eq!(buf[0], 0xB0); // UNSUBACK packet type
        assert_eq!(buf[1], 2); // Remaining length
    }

    #[test]
    fn test_decode_pingreq() {
        let mut buf = BytesMut::from(&[0xC0, 0x00][..]);
        let packet = Packet::decode(&mut buf).unwrap();
        matches!(packet, Some(Packet::PingReq));
    }

    #[test]
    fn test_decode_pingresp() {
        let mut buf = BytesMut::from(&[0xD0, 0x00][..]);
        let packet = Packet::decode(&mut buf).unwrap();
        matches!(packet, Some(Packet::PingResp));
    }

    #[test]
    fn test_decode_disconnect() {
        let mut buf = BytesMut::from(&[0xE0, 0x00][..]);
        let packet = Packet::decode(&mut buf).unwrap();
        matches!(packet, Some(Packet::Disconnect));
    }

    #[test]
    fn test_decode_connack() {
        let mut buf = BytesMut::from(&[0x20, 0x02, 0x01, 0x00][..]);
        let packet = Packet::decode(&mut buf).unwrap();
        if let Some(Packet::ConnAck {
            session_present,
            return_code,
        }) = packet
        {
            assert!(session_present);
            assert_eq!(return_code, 0);
        } else {
            panic!("Expected ConnAck packet");
        }
    }

    #[test]
    fn test_decode_puback() {
        let mut buf = BytesMut::from(&[0x40, 0x02, 0x01, 0x23][..]);
        let packet = Packet::decode(&mut buf).unwrap();
        if let Some(Packet::PubAck { packet_id }) = packet {
            assert_eq!(packet_id, 291);
        } else {
            panic!("Expected PubAck packet");
        }
    }

    #[test]
    fn test_decode_pubrec() {
        let mut buf = BytesMut::from(&[0x50, 0x02, 0x01, 0x00][..]);
        let packet = Packet::decode(&mut buf).unwrap();
        if let Some(Packet::PubRec { packet_id }) = packet {
            assert_eq!(packet_id, 256);
        } else {
            panic!("Expected PubRec packet");
        }
    }

    #[test]
    fn test_decode_pubrel() {
        let mut buf = BytesMut::from(&[0x62, 0x02, 0x01, 0x00][..]);
        let packet = Packet::decode(&mut buf).unwrap();
        if let Some(Packet::PubRel { packet_id }) = packet {
            assert_eq!(packet_id, 256);
        } else {
            panic!("Expected PubRel packet");
        }
    }

    #[test]
    fn test_decode_pubcomp() {
        let mut buf = BytesMut::from(&[0x70, 0x02, 0x01, 0x00][..]);
        let packet = Packet::decode(&mut buf).unwrap();
        if let Some(Packet::PubComp { packet_id }) = packet {
            assert_eq!(packet_id, 256);
        } else {
            panic!("Expected PubComp packet");
        }
    }

    #[test]
    fn test_decode_unsuback() {
        let mut buf = BytesMut::from(&[0xB0, 0x02, 0x01, 0x00][..]);
        let packet = Packet::decode(&mut buf).unwrap();
        if let Some(Packet::UnsubAck { packet_id }) = packet {
            assert_eq!(packet_id, 256);
        } else {
            panic!("Expected UnsubAck packet");
        }
    }

    #[test]
    fn test_decode_insufficient_bytes() {
        let mut buf = BytesMut::from(&[0xC0][..]); // Only 1 byte
        assert!(Packet::decode(&mut buf).unwrap().is_none());
    }

    #[test]
    fn test_decode_invalid_packet_type() {
        let mut buf = BytesMut::from(&[0x05, 0x00][..]); // Invalid packet type 5
        assert!(Packet::decode(&mut buf).is_err());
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
        // `10 00`: CONNECT with a zero-length body (no protocol-name prefix).
        let mut buf = BytesMut::from(&[0x10, 0x00][..]);
        assert!(matches!(
            Packet::decode(&mut buf),
            Err(MqttError::MalformedPacket)
        ));
    }

    #[test]
    fn test_decode_connect_missing_client_id_is_malformed_not_panic() {
        // Full variable header but the client-ID length prefix is absent.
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
        // Protocol name present, but level/flags/keep-alive are cut short.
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
        assert!(matches!(
            decode_string(&mut BytesMut::from(&[0x00][..])),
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
        // Incomplete headers.
        assert_eq!(frame_remaining_length(&[]), None);
        assert_eq!(frame_remaining_length(&[0x30]), None);
        assert_eq!(frame_remaining_length(&[0x30, 0x80]), None);
        // Complete headers.
        assert_eq!(frame_remaining_length(&[0x30, 0x00]), Some(0));
        assert_eq!(frame_remaining_length(&[0x30, 0x7F, 0x00]), Some(127));
        assert_eq!(frame_remaining_length(&[0x30, 0x80, 0x01]), Some(128));
        // Invalid variable-length encoding (continuation past 4 bytes).
        assert_eq!(
            frame_remaining_length(&[0x30, 0x80, 0x80, 0x80, 0x80]),
            Some(usize::MAX)
        );
    }

    #[test]
    fn test_connect_encode_decode_roundtrip() {
        let packet = Packet::Connect {
            keep_alive: 60,
            client_id: "p".to_string(),
            clean_session: true,
            username: None,
            password: None,
            will: None,
        };
        let mut buf = BytesMut::new();
        packet.encode(&mut buf);

        // The 2-byte protocol-name length prefix must be emitted, and the
        // declared remaining length must match the bytes actually written.
        assert_eq!(&buf[2..4], &[0x00, 0x04]);
        assert_eq!(buf[1] as usize, buf.len() - 2);

        let decoded = Packet::decode(&mut buf).unwrap().unwrap();
        match decoded {
            Packet::Connect {
                keep_alive,
                client_id,
                clean_session,
                ..
            } => {
                assert_eq!(keep_alive, 60);
                assert_eq!(client_id, "p");
                assert!(clean_session);
            }
            other => panic!("expected CONNECT, got {:?}", other),
        }
    }
}
