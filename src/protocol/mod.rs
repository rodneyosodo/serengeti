//! MQTT 3.1.1 and 5.0 protocol codec, packet/property types and validation.
//!
//! - [`packet`]: [`Packet`](packet::Packet) encode/decode and topic validation.
//! - [`properties`]: MQTT 5.0 property structs and variable-byte integers.
//! - [`types`]: [`ProtocolVersion`](types::ProtocolVersion), [`QoS`](types::QoS),
//!   subscription options, messages and MQTT 5.0 reason codes.

pub mod packet;
pub mod properties;
pub mod types;
