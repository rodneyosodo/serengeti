//! MQTT 5.0 property handling (spec section 2.2.2 and the per-packet
//! property lists in section 3).
//!
//! Every MQTT 5.0 packet that carries properties encodes them as a
//! Variable Byte Integer length followed by a sequence of
//! `(identifier, value)` pairs. Values use the data types from spec
//! section 1.5 (Byte, Two Byte Integer, Four Byte Integer, Variable Byte
//! Integer, UTF-8 Encoded String, Binary Data, UTF-8 String Pair).
//!
//! Parsing enforces the per-packet allowed-property sets: an unknown
//! identifier or a property that is not allowed on the packet is a
//! Protocol Error ([MQTT-2.2.2-8]); repeating a single-occurrence
//! property is a Protocol Error ([MQTT-3.1.2-6] and the per-property
//! "It is a Protocol Error to include … more than once" statements).
//! The repeatable properties are User Property (0x26) and, on PUBLISH,
//! Subscription Identifier (0x0B).

use crate::error::MqttError;
use bytes::{Buf, BufMut, Bytes, BytesMut};
use serde::{Deserialize, Serialize};

/// Property identifiers (spec Table 3-3 in section 2.2.2.2).
pub mod property_id {
    pub const PAYLOAD_FORMAT_INDICATOR: u8 = 0x01;
    pub const MESSAGE_EXPIRY_INTERVAL: u8 = 0x02;
    pub const CONTENT_TYPE: u8 = 0x03;
    pub const RESPONSE_TOPIC: u8 = 0x08;
    pub const CORRELATION_DATA: u8 = 0x09;
    pub const SUBSCRIPTION_IDENTIFIER: u8 = 0x0B;
    pub const SESSION_EXPIRY_INTERVAL: u8 = 0x11;
    pub const ASSIGNED_CLIENT_IDENTIFIER: u8 = 0x12;
    pub const SERVER_KEEP_ALIVE: u8 = 0x13;
    pub const AUTHENTICATION_METHOD: u8 = 0x15;
    pub const AUTHENTICATION_DATA: u8 = 0x16;
    pub const REQUEST_PROBLEM_INFORMATION: u8 = 0x17;
    pub const WILL_DELAY_INTERVAL: u8 = 0x18;
    pub const REQUEST_RESPONSE_INFORMATION: u8 = 0x19;
    pub const RESPONSE_INFORMATION: u8 = 0x1A;
    pub const SERVER_REFERENCE: u8 = 0x1C;
    pub const REASON_STRING: u8 = 0x1F;
    pub const RECEIVE_MAXIMUM: u8 = 0x21;
    pub const TOPIC_ALIAS_MAXIMUM: u8 = 0x22;
    pub const TOPIC_ALIAS: u8 = 0x23;
    pub const MAXIMUM_QOS: u8 = 0x24;
    pub const RETAIN_AVAILABLE: u8 = 0x25;
    pub const USER_PROPERTY: u8 = 0x26;
    pub const MAXIMUM_PACKET_SIZE: u8 = 0x27;
    pub const WILDCARD_SUBSCRIPTION_AVAILABLE: u8 = 0x28;
    pub const SUBSCRIPTION_IDENTIFIERS_AVAILABLE: u8 = 0x29;
    pub const SHARED_SUBSCRIPTION_AVAILABLE: u8 = 0x2A;
}

/// Encode a Variable Byte Integer (spec section 1.5.5): 7 bits per byte,
/// least-significant group first, continuation bit 0x80.
pub fn encode_variable_byte_integer(buf: &mut BytesMut, mut value: u32) {
    loop {
        let mut byte = (value % 128) as u8;
        value /= 128;
        if value > 0 {
            byte |= 0x80;
        }
        buf.put_u8(byte);
        if value == 0 {
            break;
        }
    }
}

/// Number of bytes `value` needs as a Variable Byte Integer.
pub fn variable_byte_integer_len(mut value: u32) -> usize {
    let mut len = 1;
    while value >= 128 {
        value /= 128;
        len += 1;
    }
    len
}

/// Decode a Variable Byte Integer from the front of `buf`, consuming it.
/// Fails on encodings longer than 4 bytes or an exhausted buffer (the
/// latter can only happen inside a frame-bounded body, i.e. malformed).
pub fn decode_variable_byte_integer(buf: &mut BytesMut) -> Result<u32, MqttError> {
    let mut multiplier: u32 = 1;
    let mut value: u32 = 0;
    for _ in 0..4 {
        if buf.is_empty() {
            return Err(MqttError::MalformedPacket);
        }
        let byte = buf.get_u8();
        value += (byte & 0x7F) as u32 * multiplier;
        if byte & 0x80 == 0 {
            return Ok(value);
        }
        multiplier *= 128;
    }
    Err(MqttError::MalformedPacket)
}

/// Validate an MQTT 5.0 UTF-8 Encoded String value (spec 1.5.4):
/// U+0000 MUST be rejected; the disallowed control/non-character code
/// points SHOULD be treated as malformed, and this broker does so.
pub fn validate_utf8_string(value: &str) -> Result<(), MqttError> {
    for ch in value.chars() {
        let cp = ch as u32;
        let disallowed = cp == 0
            || (0x01..=0x1F).contains(&cp)
            || (0x7F..=0x9F).contains(&cp)
            || (0xFDD0..=0xFDEF).contains(&cp)
            || cp & 0xFFFE == 0xFFFE;
        if disallowed {
            return Err(MqttError::MalformedPacket);
        }
    }
    Ok(())
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) enum PropertyValue {
    Byte(u8),
    TwoByte(u16),
    FourByte(u32),
    VariableByteInteger(u32),
    Utf8String(String),
    Binary(Bytes),
    StringPair(String, String),
}

impl PropertyValue {
    fn as_byte(&self) -> u8 {
        match self {
            Self::Byte(v) => *v,
            _ => unreachable!("byte property"),
        }
    }
    fn as_u16(&self) -> u16 {
        match self {
            Self::TwoByte(v) => *v,
            _ => unreachable!("two-byte property"),
        }
    }
    fn as_u32(&self) -> u32 {
        match self {
            Self::FourByte(v) => *v,
            _ => unreachable!("four-byte property"),
        }
    }
    fn as_vbi(&self) -> u32 {
        match self {
            Self::VariableByteInteger(v) => *v,
            _ => unreachable!("vbi property"),
        }
    }
    fn as_string(&self) -> String {
        match self {
            Self::Utf8String(v) => v.clone(),
            _ => unreachable!("string property"),
        }
    }
    fn as_bytes(&self) -> Bytes {
        match self {
            Self::Binary(v) => v.clone(),
            _ => unreachable!("binary property"),
        }
    }
    fn as_pair(&self) -> (String, String) {
        match self {
            Self::StringPair(k, v) => (k.clone(), v.clone()),
            _ => unreachable!("pair property"),
        }
    }
}

fn declare_property_type(id: u8) -> Option<PropertyValue> {
    // Returns a sentinel carrying the Rust type of the property value.
    use property_id::*;
    Some(match id {
        PAYLOAD_FORMAT_INDICATOR
        | REQUEST_PROBLEM_INFORMATION
        | REQUEST_RESPONSE_INFORMATION
        | MAXIMUM_QOS
        | RETAIN_AVAILABLE
        | WILDCARD_SUBSCRIPTION_AVAILABLE
        | SUBSCRIPTION_IDENTIFIERS_AVAILABLE
        | SHARED_SUBSCRIPTION_AVAILABLE => PropertyValue::Byte(0),
        SERVER_KEEP_ALIVE | RECEIVE_MAXIMUM | TOPIC_ALIAS_MAXIMUM | TOPIC_ALIAS => {
            PropertyValue::TwoByte(0)
        }
        MESSAGE_EXPIRY_INTERVAL
        | SESSION_EXPIRY_INTERVAL
        | WILL_DELAY_INTERVAL
        | MAXIMUM_PACKET_SIZE => PropertyValue::FourByte(0),
        SUBSCRIPTION_IDENTIFIER => PropertyValue::VariableByteInteger(0),
        CORRELATION_DATA | AUTHENTICATION_DATA => PropertyValue::Binary(Bytes::new()),
        USER_PROPERTY => PropertyValue::StringPair(String::new(), String::new()),
        CONTENT_TYPE
        | RESPONSE_TOPIC
        | ASSIGNED_CLIENT_IDENTIFIER
        | AUTHENTICATION_METHOD
        | RESPONSE_INFORMATION
        | SERVER_REFERENCE
        | REASON_STRING => PropertyValue::Utf8String(String::new()),
        _ => return None,
    })
}

pub(crate) fn encode_utf8_string(buf: &mut BytesMut, value: &str) {
    buf.put_u16(value.len() as u16);
    buf.put_slice(value.as_bytes());
}

pub(crate) fn encode_binary_data(buf: &mut BytesMut, value: &[u8]) {
    buf.put_u16(value.len() as u16);
    buf.put_slice(value);
}

fn decode_utf8_string(buf: &mut BytesMut) -> Result<String, MqttError> {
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
    validate_utf8_string(&value)?;
    Ok(value)
}

fn decode_binary_data(buf: &mut BytesMut) -> Result<Bytes, MqttError> {
    if buf.len() < 2 {
        return Err(MqttError::MalformedPacket);
    }
    let len = buf.get_u16() as usize;
    if buf.len() < len {
        return Err(MqttError::MalformedPacket);
    }
    Ok(buf.copy_to_bytes(len))
}

/// Parse a complete Properties block: Variable Byte Integer length then
/// that many bytes of `(identifier, value)` pairs. `allowed` is the
/// per-packet property set from the packet's section in the spec.
pub(crate) fn parse_properties(
    buf: &mut BytesMut,
    allowed: &[u8],
) -> Result<Vec<(u8, PropertyValue)>, MqttError> {
    let length = decode_variable_byte_integer(buf)? as usize;
    if buf.len() < length {
        return Err(MqttError::MalformedPacket);
    }
    let mut body = buf.split_to(length);
    let mut out = Vec::new();
    while !body.is_empty() {
        let id = body.get_u8();
        if !allowed.contains(&id) {
            // Unknown Property Identifier, or a property that must not
            // appear on this packet: Protocol Error [MQTT-2.2.2-8].
            return Err(MqttError::ProtocolError);
        }
        let value = match declare_property_type(id) {
            Some(PropertyValue::Byte(_)) => PropertyValue::Byte(body.get_u8_or_err()?),
            Some(PropertyValue::TwoByte(_)) => {
                if body.len() < 2 {
                    return Err(MqttError::MalformedPacket);
                }
                PropertyValue::TwoByte(body.get_u16())
            }
            Some(PropertyValue::FourByte(_)) => {
                if body.len() < 4 {
                    return Err(MqttError::MalformedPacket);
                }
                PropertyValue::FourByte(body.get_u32())
            }
            Some(PropertyValue::VariableByteInteger(_)) => {
                PropertyValue::VariableByteInteger(decode_variable_byte_integer(&mut body)?)
            }
            Some(PropertyValue::Binary(_)) => PropertyValue::Binary(decode_binary_data(&mut body)?),
            Some(PropertyValue::StringPair(..)) => {
                let key = decode_utf8_string(&mut body)?;
                let value = decode_utf8_string(&mut body)?;
                PropertyValue::StringPair(key, value)
            }
            Some(PropertyValue::Utf8String(_)) => {
                PropertyValue::Utf8String(decode_utf8_string(&mut body)?)
            }
            None => return Err(MqttError::ProtocolError),
        };
        out.push((id, value));
    }
    Ok(out)
}

trait GetU8OrErr {
    fn get_u8_or_err(&mut self) -> Result<u8, MqttError>;
}
impl GetU8OrErr for BytesMut {
    fn get_u8_or_err(&mut self) -> Result<u8, MqttError> {
        if self.is_empty() {
            Err(MqttError::MalformedPacket)
        } else {
            Ok(self.get_u8())
        }
    }
}

/// Encode a Properties block produced by invoking `write` into a scratch
/// buffer, then prefixing it with its Variable Byte Integer length.
pub(crate) fn encode_property_block(out: &mut BytesMut, write: impl FnOnce(&mut BytesMut)) {
    let mut body = BytesMut::new();
    write(&mut body);
    encode_variable_byte_integer(out, body.len() as u32);
    out.extend_from_slice(&body);
}

fn set_once<T>(slot: &mut Option<T>, value: Option<T>) -> Result<(), MqttError> {
    if slot.is_some() && value.is_some() {
        return Err(MqttError::ProtocolError);
    }
    if value.is_some() {
        *slot = value;
    }
    Ok(())
}

fn byte_flag(value: u8) -> Result<bool, MqttError> {
    match value {
        0 => Ok(false),
        1 => Ok(true),
        _ => Err(MqttError::ProtocolError),
    }
}

/// A `key=value` MQTT User Property (0x26). May repeat; keys may repeat.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct UserProperty {
    /// User property key.
    pub key: String,
    /// User property value.
    pub value: String,
}

impl UserProperty {
    /// Create a user property pair.
    pub fn new(key: impl Into<String>, value: impl Into<String>) -> Self {
        Self {
            key: key.into(),
            value: value.into(),
        }
    }
}

fn encode_user_property(buf: &mut BytesMut, prop: &UserProperty) {
    buf.put_u8(property_id::USER_PROPERTY);
    encode_utf8_string(buf, &prop.key);
    encode_utf8_string(buf, &prop.value);
}

fn encode_string_property(buf: &mut BytesMut, id: u8, value: &str) {
    buf.put_u8(id);
    encode_utf8_string(buf, value);
}

fn encode_binary_property(buf: &mut BytesMut, id: u8, value: &[u8]) {
    buf.put_u8(id);
    encode_binary_data(buf, value);
}

/// CONNECT properties (3.1.2.11).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct ConnectProperties {
    /// Session Expiry Interval in seconds.
    pub session_expiry_interval: Option<u32>,
    /// Receive Maximum (in-flight QoS 1/2 limit).
    pub receive_maximum: Option<u16>,
    /// Maximum Packet Size accepted by the client.
    pub maximum_packet_size: Option<u32>,
    /// Topic Alias Maximum accepted by the client.
    pub topic_alias_maximum: Option<u16>,
    /// Request Response Information flag.
    pub request_response_information: Option<bool>,
    /// Request Problem Information flag.
    pub request_problem_information: Option<bool>,
    /// MQTT 5.0 user properties.
    pub user_properties: Vec<UserProperty>,
    /// Enhanced authentication method.
    pub authentication_method: Option<String>,
    /// Enhanced authentication data.
    pub authentication_data: Option<Bytes>,
}

pub(crate) const CONNECT_ALLOWED: &[u8] = &[
    property_id::SESSION_EXPIRY_INTERVAL,
    property_id::RECEIVE_MAXIMUM,
    property_id::MAXIMUM_PACKET_SIZE,
    property_id::TOPIC_ALIAS_MAXIMUM,
    property_id::REQUEST_RESPONSE_INFORMATION,
    property_id::REQUEST_PROBLEM_INFORMATION,
    property_id::USER_PROPERTY,
    property_id::AUTHENTICATION_METHOD,
    property_id::AUTHENTICATION_DATA,
];

impl ConnectProperties {
    pub fn parse(buf: &mut BytesMut) -> Result<Self, MqttError> {
        let mut props = Self::default();
        for (id, value) in parse_properties(buf, CONNECT_ALLOWED)? {
            use property_id::*;
            match id {
                SESSION_EXPIRY_INTERVAL => {
                    set_once(&mut props.session_expiry_interval, Some(value.as_u32()))?
                }
                RECEIVE_MAXIMUM => {
                    let v = value.as_u16();
                    if v == 0 {
                        return Err(MqttError::ProtocolError);
                    }
                    set_once(&mut props.receive_maximum, Some(v))?
                }
                MAXIMUM_PACKET_SIZE => {
                    let v = value.as_u32();
                    if v == 0 {
                        return Err(MqttError::ProtocolError);
                    }
                    set_once(&mut props.maximum_packet_size, Some(v))?
                }
                TOPIC_ALIAS_MAXIMUM => {
                    set_once(&mut props.topic_alias_maximum, Some(value.as_u16()))?
                }
                REQUEST_RESPONSE_INFORMATION => set_once(
                    &mut props.request_response_information,
                    Some(byte_flag(value.as_byte())?),
                )?,
                REQUEST_PROBLEM_INFORMATION => set_once(
                    &mut props.request_problem_information,
                    Some(byte_flag(value.as_byte())?),
                )?,
                USER_PROPERTY => {
                    let (k, v) = value.as_pair();
                    props.user_properties.push(UserProperty::new(k, v));
                }
                AUTHENTICATION_METHOD => {
                    set_once(&mut props.authentication_method, Some(value.as_string()))?
                }
                AUTHENTICATION_DATA => {
                    set_once(&mut props.authentication_data, Some(value.as_bytes()))?
                }
                _ => unreachable!(),
            }
        }
        Ok(props)
    }

    pub fn encode_into(&self, out: &mut BytesMut) {
        use property_id::*;
        encode_property_block(out, |buf| {
            if let Some(v) = self.session_expiry_interval {
                buf.put_u8(SESSION_EXPIRY_INTERVAL);
                buf.put_u32(v);
            }
            if let Some(v) = self.receive_maximum {
                buf.put_u8(RECEIVE_MAXIMUM);
                buf.put_u16(v);
            }
            if let Some(v) = self.maximum_packet_size {
                buf.put_u8(MAXIMUM_PACKET_SIZE);
                buf.put_u32(v);
            }
            if let Some(v) = self.topic_alias_maximum {
                buf.put_u8(TOPIC_ALIAS_MAXIMUM);
                buf.put_u16(v);
            }
            if let Some(v) = self.request_response_information {
                buf.put_u8(REQUEST_RESPONSE_INFORMATION);
                buf.put_u8(u8::from(v));
            }
            if let Some(v) = self.request_problem_information {
                buf.put_u8(REQUEST_PROBLEM_INFORMATION);
                buf.put_u8(u8::from(v));
            }
            for prop in &self.user_properties {
                encode_user_property(buf, prop);
            }
            if let Some(v) = &self.authentication_method {
                encode_string_property(buf, AUTHENTICATION_METHOD, v);
            }
            if let Some(v) = &self.authentication_data {
                encode_binary_property(buf, AUTHENTICATION_DATA, v);
            }
        });
    }
}

/// CONNACK properties (3.2.2.3).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct ConnackProperties {
    /// Session Expiry Interval in seconds.
    pub session_expiry_interval: Option<u32>,
    /// Server Receive Maximum.
    pub receive_maximum: Option<u16>,
    /// Maximum QoS supported by the server.
    pub maximum_qos: Option<u8>,
    /// Whether retained messages are available.
    pub retain_available: Option<u8>,
    /// Maximum packet size accepted by the server.
    pub maximum_packet_size: Option<u32>,
    /// Server-assigned client identifier.
    pub assigned_client_identifier: Option<String>,
    /// Topic Alias Maximum accepted by the server.
    pub topic_alias_maximum: Option<u16>,
    /// Human-readable reason string.
    pub reason_string: Option<String>,
    /// MQTT 5.0 user properties.
    pub user_properties: Vec<UserProperty>,
    /// Whether wildcard subscriptions are available.
    pub wildcard_subscription_available: Option<u8>,
    /// Whether subscription identifiers are available.
    pub subscription_identifiers_available: Option<u8>,
    /// Whether shared subscriptions are available.
    pub shared_subscription_available: Option<u8>,
    /// Server Keep Alive override.
    pub server_keep_alive: Option<u16>,
    /// Response information for request/response flows.
    pub response_information: Option<String>,
    /// Alternate server reference.
    pub server_reference: Option<String>,
    /// Enhanced authentication method.
    pub authentication_method: Option<String>,
    /// Enhanced authentication data.
    pub authentication_data: Option<Bytes>,
}

pub(crate) const CONNACK_ALLOWED: &[u8] = &[
    property_id::SESSION_EXPIRY_INTERVAL,
    property_id::RECEIVE_MAXIMUM,
    property_id::MAXIMUM_QOS,
    property_id::RETAIN_AVAILABLE,
    property_id::MAXIMUM_PACKET_SIZE,
    property_id::ASSIGNED_CLIENT_IDENTIFIER,
    property_id::TOPIC_ALIAS_MAXIMUM,
    property_id::REASON_STRING,
    property_id::USER_PROPERTY,
    property_id::WILDCARD_SUBSCRIPTION_AVAILABLE,
    property_id::SUBSCRIPTION_IDENTIFIERS_AVAILABLE,
    property_id::SHARED_SUBSCRIPTION_AVAILABLE,
    property_id::SERVER_KEEP_ALIVE,
    property_id::RESPONSE_INFORMATION,
    property_id::SERVER_REFERENCE,
    property_id::AUTHENTICATION_METHOD,
    property_id::AUTHENTICATION_DATA,
];

impl ConnackProperties {
    pub fn parse(buf: &mut BytesMut) -> Result<Self, MqttError> {
        let mut props = Self::default();
        for (id, value) in parse_properties(buf, CONNACK_ALLOWED)? {
            use property_id::*;
            match id {
                SESSION_EXPIRY_INTERVAL => {
                    set_once(&mut props.session_expiry_interval, Some(value.as_u32()))?
                }
                RECEIVE_MAXIMUM => {
                    let v = value.as_u16();
                    if v == 0 {
                        return Err(MqttError::ProtocolError);
                    }
                    set_once(&mut props.receive_maximum, Some(v))?
                }
                MAXIMUM_QOS => {
                    let v = value.as_byte();
                    if v > 1 {
                        return Err(MqttError::ProtocolError);
                    }
                    set_once(&mut props.maximum_qos, Some(v))?
                }
                RETAIN_AVAILABLE => {
                    let v = value.as_byte();
                    if v > 1 {
                        return Err(MqttError::ProtocolError);
                    }
                    set_once(&mut props.retain_available, Some(v))?
                }
                MAXIMUM_PACKET_SIZE => {
                    let v = value.as_u32();
                    if v == 0 {
                        return Err(MqttError::ProtocolError);
                    }
                    set_once(&mut props.maximum_packet_size, Some(v))?
                }
                ASSIGNED_CLIENT_IDENTIFIER => set_once(
                    &mut props.assigned_client_identifier,
                    Some(value.as_string()),
                )?,
                TOPIC_ALIAS_MAXIMUM => {
                    set_once(&mut props.topic_alias_maximum, Some(value.as_u16()))?
                }
                REASON_STRING => set_once(&mut props.reason_string, Some(value.as_string()))?,
                USER_PROPERTY => {
                    let (k, v) = value.as_pair();
                    props.user_properties.push(UserProperty::new(k, v));
                }
                WILDCARD_SUBSCRIPTION_AVAILABLE => {
                    let v = value.as_byte();
                    if v > 1 {
                        return Err(MqttError::ProtocolError);
                    }
                    set_once(&mut props.wildcard_subscription_available, Some(v))?
                }
                SUBSCRIPTION_IDENTIFIERS_AVAILABLE => {
                    let v = value.as_byte();
                    if v > 1 {
                        return Err(MqttError::ProtocolError);
                    }
                    set_once(&mut props.subscription_identifiers_available, Some(v))?
                }
                SHARED_SUBSCRIPTION_AVAILABLE => {
                    let v = value.as_byte();
                    if v > 1 {
                        return Err(MqttError::ProtocolError);
                    }
                    set_once(&mut props.shared_subscription_available, Some(v))?
                }
                SERVER_KEEP_ALIVE => set_once(&mut props.server_keep_alive, Some(value.as_u16()))?,
                RESPONSE_INFORMATION => {
                    set_once(&mut props.response_information, Some(value.as_string()))?
                }
                SERVER_REFERENCE => set_once(&mut props.server_reference, Some(value.as_string()))?,
                AUTHENTICATION_METHOD => {
                    set_once(&mut props.authentication_method, Some(value.as_string()))?
                }
                AUTHENTICATION_DATA => {
                    set_once(&mut props.authentication_data, Some(value.as_bytes()))?
                }
                _ => unreachable!(),
            }
        }
        Ok(props)
    }

    pub fn encode_into(&self, out: &mut BytesMut) {
        use property_id::*;
        encode_property_block(out, |buf| {
            if let Some(v) = self.session_expiry_interval {
                buf.put_u8(SESSION_EXPIRY_INTERVAL);
                buf.put_u32(v);
            }
            if let Some(v) = self.receive_maximum {
                buf.put_u8(RECEIVE_MAXIMUM);
                buf.put_u16(v);
            }
            if let Some(v) = self.maximum_qos {
                buf.put_u8(MAXIMUM_QOS);
                buf.put_u8(v);
            }
            if let Some(v) = self.retain_available {
                buf.put_u8(RETAIN_AVAILABLE);
                buf.put_u8(v);
            }
            if let Some(v) = self.maximum_packet_size {
                buf.put_u8(MAXIMUM_PACKET_SIZE);
                buf.put_u32(v);
            }
            if let Some(v) = &self.assigned_client_identifier {
                encode_string_property(buf, ASSIGNED_CLIENT_IDENTIFIER, v);
            }
            if let Some(v) = self.topic_alias_maximum {
                buf.put_u8(TOPIC_ALIAS_MAXIMUM);
                buf.put_u16(v);
            }
            if let Some(v) = &self.reason_string {
                encode_string_property(buf, REASON_STRING, v);
            }
            for prop in &self.user_properties {
                encode_user_property(buf, prop);
            }
            if let Some(v) = self.wildcard_subscription_available {
                buf.put_u8(WILDCARD_SUBSCRIPTION_AVAILABLE);
                buf.put_u8(v);
            }
            if let Some(v) = self.subscription_identifiers_available {
                buf.put_u8(SUBSCRIPTION_IDENTIFIERS_AVAILABLE);
                buf.put_u8(v);
            }
            if let Some(v) = self.shared_subscription_available {
                buf.put_u8(SHARED_SUBSCRIPTION_AVAILABLE);
                buf.put_u8(v);
            }
            if let Some(v) = self.server_keep_alive {
                buf.put_u8(SERVER_KEEP_ALIVE);
                buf.put_u16(v);
            }
            if let Some(v) = &self.response_information {
                encode_string_property(buf, RESPONSE_INFORMATION, v);
            }
            if let Some(v) = &self.server_reference {
                encode_string_property(buf, SERVER_REFERENCE, v);
            }
            if let Some(v) = &self.authentication_method {
                encode_string_property(buf, AUTHENTICATION_METHOD, v);
            }
            if let Some(v) = &self.authentication_data {
                encode_binary_property(buf, AUTHENTICATION_DATA, v);
            }
        });
    }
}

/// PUBLISH properties (3.3.2.3). `topic_alias` and
/// `subscription_identifiers` are delivery-scoped: they are resolved /
/// assigned per connection and stripped before a message is retained.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct PublishProperties {
    /// Payload Format Indicator (0 = bytes, 1 = UTF-8).
    pub payload_format_indicator: Option<u8>,
    /// Message Expiry Interval in seconds.
    pub message_expiry_interval: Option<u32>,
    /// Topic Alias (delivery-scoped).
    pub topic_alias: Option<u16>,
    /// Response Topic for request/response flows.
    pub response_topic: Option<String>,
    /// Correlation Data for request/response flows.
    pub correlation_data: Option<Bytes>,
    /// Subscription Identifiers (delivery-scoped).
    pub subscription_identifiers: Vec<u32>,
    /// Content Type string.
    pub content_type: Option<String>,
    /// MQTT 5.0 user properties.
    pub user_properties: Vec<UserProperty>,
}

pub(crate) const PUBLISH_ALLOWED: &[u8] = &[
    property_id::PAYLOAD_FORMAT_INDICATOR,
    property_id::MESSAGE_EXPIRY_INTERVAL,
    property_id::TOPIC_ALIAS,
    property_id::RESPONSE_TOPIC,
    property_id::CORRELATION_DATA,
    property_id::SUBSCRIPTION_IDENTIFIER,
    property_id::CONTENT_TYPE,
    property_id::USER_PROPERTY,
];

impl PublishProperties {
    pub fn parse(buf: &mut BytesMut) -> Result<Self, MqttError> {
        let mut props = Self::default();
        for (id, value) in parse_properties(buf, PUBLISH_ALLOWED)? {
            use property_id::*;
            match id {
                PAYLOAD_FORMAT_INDICATOR => {
                    let v = value.as_byte();
                    if v > 1 {
                        return Err(MqttError::ProtocolError);
                    }
                    set_once(&mut props.payload_format_indicator, Some(v))?
                }
                MESSAGE_EXPIRY_INTERVAL => {
                    set_once(&mut props.message_expiry_interval, Some(value.as_u32()))?
                }
                TOPIC_ALIAS => {
                    let v = value.as_u16();
                    if v == 0 {
                        return Err(MqttError::ProtocolError);
                    }
                    set_once(&mut props.topic_alias, Some(v))?
                }
                RESPONSE_TOPIC => {
                    let v = value.as_string();
                    if v.is_empty() || v.contains('+') || v.contains('#') {
                        return Err(MqttError::ProtocolError);
                    }
                    set_once(&mut props.response_topic, Some(v))?
                }
                CORRELATION_DATA => set_once(&mut props.correlation_data, Some(value.as_bytes()))?,
                SUBSCRIPTION_IDENTIFIER => {
                    let v = value.as_vbi();
                    if v == 0 {
                        return Err(MqttError::ProtocolError);
                    }
                    props.subscription_identifiers.push(v);
                }
                CONTENT_TYPE => set_once(&mut props.content_type, Some(value.as_string()))?,
                USER_PROPERTY => {
                    let (k, v) = value.as_pair();
                    props.user_properties.push(UserProperty::new(k, v));
                }
                _ => unreachable!(),
            }
        }
        Ok(props)
    }

    pub fn encode_into(&self, out: &mut BytesMut) {
        use property_id::*;
        encode_property_block(out, |buf| {
            if let Some(v) = self.payload_format_indicator {
                buf.put_u8(PAYLOAD_FORMAT_INDICATOR);
                buf.put_u8(v);
            }
            if let Some(v) = self.message_expiry_interval {
                buf.put_u8(MESSAGE_EXPIRY_INTERVAL);
                buf.put_u32(v);
            }
            if let Some(v) = self.topic_alias {
                buf.put_u8(TOPIC_ALIAS);
                buf.put_u16(v);
            }
            if let Some(v) = &self.response_topic {
                encode_string_property(buf, RESPONSE_TOPIC, v);
            }
            if let Some(v) = &self.correlation_data {
                encode_binary_property(buf, CORRELATION_DATA, v);
            }
            for id in &self.subscription_identifiers {
                buf.put_u8(SUBSCRIPTION_IDENTIFIER);
                encode_variable_byte_integer(buf, *id);
            }
            if let Some(v) = &self.content_type {
                encode_string_property(buf, CONTENT_TYPE, v);
            }
            for prop in &self.user_properties {
                encode_user_property(buf, prop);
            }
        });
    }

    pub fn is_empty(&self) -> bool {
        self.payload_format_indicator.is_none()
            && self.message_expiry_interval.is_none()
            && self.topic_alias.is_none()
            && self.response_topic.is_none()
            && self.correlation_data.is_none()
            && self.subscription_identifiers.is_empty()
            && self.content_type.is_none()
            && self.user_properties.is_empty()
    }

    /// Remove delivery-scoped fields before storing a retained message.
    pub fn strip_delivery_fields(&mut self) {
        self.topic_alias = None;
        self.subscription_identifiers.clear();
    }
}

/// Will properties (3.1.3.2), carried in CONNECT before the Will Topic.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct WillProperties {
    /// Will Delay Interval in seconds.
    pub will_delay_interval: Option<u32>,
    /// Payload Format Indicator (0 = bytes, 1 = UTF-8).
    pub payload_format_indicator: Option<u8>,
    /// Message Expiry Interval in seconds.
    pub message_expiry_interval: Option<u32>,
    /// Content Type string.
    pub content_type: Option<String>,
    /// Response Topic for request/response flows.
    pub response_topic: Option<String>,
    /// Correlation Data for request/response flows.
    pub correlation_data: Option<Bytes>,
    /// MQTT 5.0 user properties.
    pub user_properties: Vec<UserProperty>,
}

pub(crate) const WILL_ALLOWED: &[u8] = &[
    property_id::WILL_DELAY_INTERVAL,
    property_id::PAYLOAD_FORMAT_INDICATOR,
    property_id::MESSAGE_EXPIRY_INTERVAL,
    property_id::CONTENT_TYPE,
    property_id::RESPONSE_TOPIC,
    property_id::CORRELATION_DATA,
    property_id::USER_PROPERTY,
];

impl WillProperties {
    pub fn parse(buf: &mut BytesMut) -> Result<Self, MqttError> {
        let mut props = Self::default();
        for (id, value) in parse_properties(buf, WILL_ALLOWED)? {
            use property_id::*;
            match id {
                WILL_DELAY_INTERVAL => {
                    set_once(&mut props.will_delay_interval, Some(value.as_u32()))?
                }
                PAYLOAD_FORMAT_INDICATOR => {
                    let v = value.as_byte();
                    if v > 1 {
                        return Err(MqttError::ProtocolError);
                    }
                    set_once(&mut props.payload_format_indicator, Some(v))?
                }
                MESSAGE_EXPIRY_INTERVAL => {
                    set_once(&mut props.message_expiry_interval, Some(value.as_u32()))?
                }
                CONTENT_TYPE => set_once(&mut props.content_type, Some(value.as_string()))?,
                RESPONSE_TOPIC => {
                    let v = value.as_string();
                    if v.is_empty() || v.contains('+') || v.contains('#') {
                        return Err(MqttError::ProtocolError);
                    }
                    set_once(&mut props.response_topic, Some(v))?
                }
                CORRELATION_DATA => set_once(&mut props.correlation_data, Some(value.as_bytes()))?,
                USER_PROPERTY => {
                    let (k, v) = value.as_pair();
                    props.user_properties.push(UserProperty::new(k, v));
                }
                _ => unreachable!(),
            }
        }
        Ok(props)
    }

    pub fn encode_into(&self, out: &mut BytesMut) {
        use property_id::*;
        encode_property_block(out, |buf| {
            if let Some(v) = self.will_delay_interval {
                buf.put_u8(WILL_DELAY_INTERVAL);
                buf.put_u32(v);
            }
            if let Some(v) = self.payload_format_indicator {
                buf.put_u8(PAYLOAD_FORMAT_INDICATOR);
                buf.put_u8(v);
            }
            if let Some(v) = self.message_expiry_interval {
                buf.put_u8(MESSAGE_EXPIRY_INTERVAL);
                buf.put_u32(v);
            }
            if let Some(v) = &self.content_type {
                encode_string_property(buf, CONTENT_TYPE, v);
            }
            if let Some(v) = &self.response_topic {
                encode_string_property(buf, RESPONSE_TOPIC, v);
            }
            if let Some(v) = &self.correlation_data {
                encode_binary_property(buf, CORRELATION_DATA, v);
            }
            for prop in &self.user_properties {
                encode_user_property(buf, prop);
            }
        });
    }

    /// The application-message properties this will becomes when the
    /// broker publishes it (Will Delay is connection-scoped, not message).
    pub fn to_publish_properties(&self) -> PublishProperties {
        PublishProperties {
            payload_format_indicator: self.payload_format_indicator,
            message_expiry_interval: self.message_expiry_interval,
            content_type: self.content_type.clone(),
            response_topic: self.response_topic.clone(),
            correlation_data: self.correlation_data.clone(),
            user_properties: self.user_properties.clone(),
            ..Default::default()
        }
    }
}

/// Properties of PUBACK / PUBREC / PUBREL / PUBCOMP / SUBACK / UNSUBACK:
/// Reason String and User Property only (3.4.2.2 and siblings).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct AckProperties {
    /// Human-readable reason string.
    pub reason_string: Option<String>,
    /// MQTT 5.0 user properties.
    pub user_properties: Vec<UserProperty>,
}

pub(crate) const ACK_ALLOWED: &[u8] = &[property_id::REASON_STRING, property_id::USER_PROPERTY];

impl AckProperties {
    pub fn parse(buf: &mut BytesMut) -> Result<Self, MqttError> {
        let mut props = Self::default();
        for (id, value) in parse_properties(buf, ACK_ALLOWED)? {
            match id {
                property_id::REASON_STRING => {
                    set_once(&mut props.reason_string, Some(value.as_string()))?
                }
                property_id::USER_PROPERTY => {
                    let (k, v) = value.as_pair();
                    props.user_properties.push(UserProperty::new(k, v));
                }
                _ => unreachable!(),
            }
        }
        Ok(props)
    }

    pub fn encode_into(&self, out: &mut BytesMut) {
        encode_property_block(out, |buf| {
            if let Some(v) = &self.reason_string {
                encode_string_property(buf, property_id::REASON_STRING, v);
            }
            for prop in &self.user_properties {
                encode_user_property(buf, prop);
            }
        });
    }

    pub fn is_empty(&self) -> bool {
        self.reason_string.is_none() && self.user_properties.is_empty()
    }
}

/// SUBSCRIBE properties (3.8.2.1).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct SubscribeProperties {
    /// Subscription Identifier attached to all filters in the SUBSCRIBE.
    pub subscription_identifier: Option<u32>,
    /// MQTT 5.0 user properties.
    pub user_properties: Vec<UserProperty>,
}

pub(crate) const SUBSCRIBE_ALLOWED: &[u8] = &[
    property_id::SUBSCRIPTION_IDENTIFIER,
    property_id::USER_PROPERTY,
];

impl SubscribeProperties {
    pub fn parse(buf: &mut BytesMut) -> Result<Self, MqttError> {
        let mut props = Self::default();
        for (id, value) in parse_properties(buf, SUBSCRIBE_ALLOWED)? {
            match id {
                property_id::SUBSCRIPTION_IDENTIFIER => {
                    let v = value.as_vbi();
                    if v == 0 {
                        return Err(MqttError::ProtocolError);
                    }
                    set_once(&mut props.subscription_identifier, Some(v))?
                }
                property_id::USER_PROPERTY => {
                    let (k, v) = value.as_pair();
                    props.user_properties.push(UserProperty::new(k, v));
                }
                _ => unreachable!(),
            }
        }
        Ok(props)
    }

    pub fn encode_into(&self, out: &mut BytesMut) {
        encode_property_block(out, |buf| {
            if let Some(v) = self.subscription_identifier {
                buf.put_u8(property_id::SUBSCRIPTION_IDENTIFIER);
                encode_variable_byte_integer(buf, v);
            }
            for prop in &self.user_properties {
                encode_user_property(buf, prop);
            }
        });
    }
}

/// UNSUBSCRIBE properties (3.10.2.1): User Property only.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct UnsubscribeProperties {
    /// MQTT 5.0 user properties.
    pub user_properties: Vec<UserProperty>,
}

impl UnsubscribeProperties {
    pub fn parse(buf: &mut BytesMut) -> Result<Self, MqttError> {
        let mut props = Self::default();
        for (id, value) in parse_properties(buf, &[property_id::USER_PROPERTY])? {
            let _ = id;
            let (k, v) = value.as_pair();
            props.user_properties.push(UserProperty::new(k, v));
        }
        Ok(props)
    }

    pub fn encode_into(&self, out: &mut BytesMut) {
        encode_property_block(out, |buf| {
            for prop in &self.user_properties {
                encode_user_property(buf, prop);
            }
        });
    }
}

/// DISCONNECT properties (3.14.2.2).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct DisconnectProperties {
    /// Updated Session Expiry Interval in seconds.
    pub session_expiry_interval: Option<u32>,
    /// Human-readable reason string.
    pub reason_string: Option<String>,
    /// MQTT 5.0 user properties.
    pub user_properties: Vec<UserProperty>,
    /// Alternate server reference.
    pub server_reference: Option<String>,
}

pub(crate) const DISCONNECT_ALLOWED: &[u8] = &[
    property_id::SESSION_EXPIRY_INTERVAL,
    property_id::REASON_STRING,
    property_id::USER_PROPERTY,
    property_id::SERVER_REFERENCE,
];

impl DisconnectProperties {
    pub fn parse(buf: &mut BytesMut) -> Result<Self, MqttError> {
        let mut props = Self::default();
        for (id, value) in parse_properties(buf, DISCONNECT_ALLOWED)? {
            use property_id::*;
            match id {
                SESSION_EXPIRY_INTERVAL => {
                    set_once(&mut props.session_expiry_interval, Some(value.as_u32()))?
                }
                REASON_STRING => set_once(&mut props.reason_string, Some(value.as_string()))?,
                USER_PROPERTY => {
                    let (k, v) = value.as_pair();
                    props.user_properties.push(UserProperty::new(k, v));
                }
                SERVER_REFERENCE => set_once(&mut props.server_reference, Some(value.as_string()))?,
                _ => unreachable!(),
            }
        }
        Ok(props)
    }

    pub fn encode_into(&self, out: &mut BytesMut) {
        use property_id::*;
        encode_property_block(out, |buf| {
            if let Some(v) = self.session_expiry_interval {
                buf.put_u8(SESSION_EXPIRY_INTERVAL);
                buf.put_u32(v);
            }
            if let Some(v) = &self.reason_string {
                encode_string_property(buf, REASON_STRING, v);
            }
            for prop in &self.user_properties {
                encode_user_property(buf, prop);
            }
            if let Some(v) = &self.server_reference {
                encode_string_property(buf, SERVER_REFERENCE, v);
            }
        });
    }
}

/// AUTH properties (3.15.2.2).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct AuthProperties {
    /// Enhanced authentication method.
    pub authentication_method: Option<String>,
    /// Enhanced authentication data.
    pub authentication_data: Option<Bytes>,
    /// Human-readable reason string.
    pub reason_string: Option<String>,
    /// MQTT 5.0 user properties.
    pub user_properties: Vec<UserProperty>,
}

pub(crate) const AUTH_ALLOWED: &[u8] = &[
    property_id::AUTHENTICATION_METHOD,
    property_id::AUTHENTICATION_DATA,
    property_id::REASON_STRING,
    property_id::USER_PROPERTY,
];

impl AuthProperties {
    pub fn parse(buf: &mut BytesMut) -> Result<Self, MqttError> {
        let mut props = Self::default();
        for (id, value) in parse_properties(buf, AUTH_ALLOWED)? {
            use property_id::*;
            match id {
                AUTHENTICATION_METHOD => {
                    set_once(&mut props.authentication_method, Some(value.as_string()))?
                }
                AUTHENTICATION_DATA => {
                    set_once(&mut props.authentication_data, Some(value.as_bytes()))?
                }
                REASON_STRING => set_once(&mut props.reason_string, Some(value.as_string()))?,
                USER_PROPERTY => {
                    let (k, v) = value.as_pair();
                    props.user_properties.push(UserProperty::new(k, v));
                }
                _ => unreachable!(),
            }
        }
        Ok(props)
    }

    pub fn encode_into(&self, out: &mut BytesMut) {
        use property_id::*;
        encode_property_block(out, |buf| {
            if let Some(v) = &self.authentication_method {
                encode_string_property(buf, AUTHENTICATION_METHOD, v);
            }
            if let Some(v) = &self.authentication_data {
                encode_binary_property(buf, AUTHENTICATION_DATA, v);
            }
            if let Some(v) = &self.reason_string {
                encode_string_property(buf, REASON_STRING, v);
            }
            for prop in &self.user_properties {
                encode_user_property(buf, prop);
            }
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn vbi_encode_decode_boundaries() {
        for value in [0u32, 127, 128, 16383, 16384, 2097151, 2097152, 268435455] {
            let mut buf = BytesMut::new();
            encode_variable_byte_integer(&mut buf, value);
            assert_eq!(buf.len(), variable_byte_integer_len(value), "value {value}");
            assert_eq!(decode_variable_byte_integer(&mut buf).unwrap(), value);
            assert!(buf.is_empty());
        }
    }

    #[test]
    fn vbi_rejects_five_byte_encoding_and_truncation() {
        let mut buf = BytesMut::from(&[0x80, 0x80, 0x80, 0x80, 0x01][..]);
        assert!(decode_variable_byte_integer(&mut buf).is_err());
        let mut buf = BytesMut::from(&[0x80][..]);
        assert!(decode_variable_byte_integer(&mut buf).is_err());
    }

    #[test]
    fn publish_properties_roundtrip() {
        let props = PublishProperties {
            payload_format_indicator: Some(1),
            message_expiry_interval: Some(60),
            topic_alias: Some(7),
            response_topic: Some("resp/topic".into()),
            correlation_data: Some(Bytes::from_static(b"corr")),
            subscription_identifiers: vec![11, 22],
            content_type: Some("application/json".into()),
            user_properties: vec![UserProperty::new("k", "v"), UserProperty::new("k2", "v2")],
        };
        let mut buf = BytesMut::new();
        props.encode_into(&mut buf);
        let decoded = PublishProperties::parse(&mut buf).unwrap();
        assert_eq!(decoded, props);
        assert!(buf.is_empty());
    }

    #[test]
    fn connect_properties_roundtrip_and_zero_rejected() {
        let props = ConnectProperties {
            session_expiry_interval: Some(3600),
            receive_maximum: Some(10),
            maximum_packet_size: Some(1 << 20),
            topic_alias_maximum: Some(16),
            request_response_information: Some(true),
            request_problem_information: Some(false),
            user_properties: vec![UserProperty::new("a", "b")],
            authentication_method: None,
            authentication_data: None,
        };
        let mut buf = BytesMut::new();
        props.encode_into(&mut buf);
        assert_eq!(ConnectProperties::parse(&mut buf).unwrap(), props);

        // Receive Maximum 0 is a Protocol Error.
        let mut buf = BytesMut::new();
        encode_property_block(&mut buf, |b| {
            b.put_u8(property_id::RECEIVE_MAXIMUM);
            b.put_u16(0);
        });
        assert!(matches!(
            ConnectProperties::parse(&mut buf),
            Err(MqttError::ProtocolError)
        ));
    }

    #[test]
    fn unknown_and_disallowed_properties_are_protocol_errors() {
        // 0x7F is not a defined Property Identifier.
        let mut buf = BytesMut::new();
        encode_property_block(&mut buf, |b| {
            b.put_u8(0x7F);
            b.put_u8(0);
        });
        assert!(matches!(
            PublishProperties::parse(&mut buf),
            Err(MqttError::ProtocolError)
        ));

        // Session Expiry (0x11) is defined but not allowed on PUBLISH.
        let mut buf = BytesMut::new();
        encode_property_block(&mut buf, |b| {
            b.put_u8(property_id::SESSION_EXPIRY_INTERVAL);
            b.put_u32(5);
        });
        assert!(matches!(
            PublishProperties::parse(&mut buf),
            Err(MqttError::ProtocolError)
        ));
    }

    #[test]
    fn duplicate_single_property_is_protocol_error_but_user_property_repeats() {
        let mut buf = BytesMut::new();
        encode_property_block(&mut buf, |b| {
            for _ in 0..2 {
                b.put_u8(property_id::CONTENT_TYPE);
                encode_utf8_string(b, "text/plain");
            }
            for _ in 0..2 {
                encode_user_property(b, &UserProperty::new("k", "v"));
            }
        });
        assert!(matches!(
            PublishProperties::parse(&mut buf),
            Err(MqttError::ProtocolError)
        ));

        let mut buf = BytesMut::new();
        encode_property_block(&mut buf, |b| {
            for _ in 0..2 {
                encode_user_property(b, &UserProperty::new("k", "v"));
            }
        });
        let parsed = PublishProperties::parse(&mut buf).unwrap();
        assert_eq!(parsed.user_properties.len(), 2);
    }

    #[test]
    fn utf8_string_validation_rejects_controls_and_noncharacters() {
        assert!(validate_utf8_string("hello/world").is_ok());
        assert!(validate_utf8_string("a\u{0}b").is_err());
        assert!(validate_utf8_string("a\u{7}b").is_err());
        assert!(validate_utf8_string("a\u{85}b").is_err());
        assert!(validate_utf8_string("a\u{FDD0}b").is_err());
        assert!(validate_utf8_string("a\u{FFFE}b").is_err());
        assert!(validate_utf8_string("a\u{1FFFE}b").is_err());
    }

    #[test]
    fn truncated_property_block_is_malformed() {
        // Declared length 10 but only 1 byte follows.
        let mut buf = BytesMut::from(&[10u8, 0x03][..]);
        assert!(matches!(
            PublishProperties::parse(&mut buf),
            Err(MqttError::MalformedPacket)
        ));
        // Property length prefix itself truncated (VBI continuation only).
        let mut buf = BytesMut::from(&[0x80][..]);
        assert!(PublishProperties::parse(&mut buf).is_err());
    }
}
