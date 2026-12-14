#[cfg(not(target_family = "wasm"))]
pub mod redb;
pub mod retained;
use crate::{error::MqttError, protocol::types::Message};
use async_trait::async_trait;
#[cfg(not(target_family = "wasm"))]
pub use redb::RedbStorage;
pub use retained::RetainedMemoryStorage;
use std::sync::Arc;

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
