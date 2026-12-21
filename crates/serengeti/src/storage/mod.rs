//! Retained-message storage backends.
//!
//! [`RetainedStorage`] is the async abstraction used by the broker to persist
//! the latest retained message per topic. [`RetainedMemoryStorage`] is a
//! lock-free in-memory implementation; [`RedbStorage`] persists to a Redb
//! database on native targets.

#[cfg(not(target_family = "wasm"))]
pub mod redb;
pub mod retained;
use crate::{error::MqttError, protocol::types::Message};
use async_trait::async_trait;
#[cfg(not(target_family = "wasm"))]
pub use redb::RedbStorage;
pub use retained::RetainedMemoryStorage;
use std::sync::Arc;

/// Pluggable backend for retained messages.
///
/// Implementations must be safe to share across concurrent sessions. The
/// broker stores/removes retained messages here and queries them with MQTT
/// topic filters (including `+` and `#`) when clients subscribe.
#[async_trait]
pub trait RetainedStorage: Send + Sync {
    /// Store a retained message for a topic
    async fn store_retained(&self, topic: Arc<str>, message: Arc<Message>)
    -> Result<(), MqttError>;

    /// Get a retained message for a topic
    #[allow(dead_code)]
    async fn get_retained(&self, topic: &str) -> Result<Option<Arc<Message>>, MqttError>;

    /// Delete a retained message for a topic
    #[allow(dead_code)]
    async fn delete_retained(&self, topic: &str) -> Result<(), MqttError>;

    /// Get all retained messages matching a topic pattern (with wildcards)
    async fn get_matching(&self, pattern: &str)
    -> Result<Vec<(Arc<str>, Arc<Message>)>, MqttError>;

    /// Clear all retained messages
    #[allow(dead_code)]
    async fn clear(&self) -> Result<(), MqttError>;
}
