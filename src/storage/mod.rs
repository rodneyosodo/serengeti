pub mod redb;
pub mod retained;
use crate::{error::MqttError, protocol::types::Message};
use async_trait::async_trait;
pub use redb::RedbStorage;
pub use retained::RetainedMemoryStorage;
use std::sync::Arc;

#[async_trait]
pub trait RetainedStorage: Send + Sync {
    /// Store a retained message for a topic
    async fn store_retained(
        &mut self,
        topic: String,
        message: Arc<Message>,
    ) -> Result<(), MqttError>;

    /// Get a retained message for a topic
    #[allow(dead_code)]
    async fn get_retained(&self, topic: &str) -> Result<Option<Arc<Message>>, MqttError>;

    /// Delete a retained message for a topic
    #[allow(dead_code)]
    async fn delete_retained(&mut self, topic: &str) -> Result<(), MqttError>;

    /// Get all retained messages matching a topic pattern (with wildcards)
    async fn get_matching(&self, pattern: &str) -> Result<Vec<(String, Arc<Message>)>, MqttError>;

    /// Clear all retained messages
    #[allow(dead_code)]
    async fn clear(&mut self) -> Result<(), MqttError>;
}
