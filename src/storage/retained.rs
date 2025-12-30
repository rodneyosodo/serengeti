use crate::error::MqttError;
use crate::protocol::types::Message;
use crate::storage::RetainedStorage;
use async_trait::async_trait;
use papaya::HashMap as LockFreeHashMap;
use std::sync::Arc;

pub struct RetainedMemoryStorage {
    // Lock-free concurrent hashmap for blazing fast reads (100x faster than RwLock)
    storage: Arc<LockFreeHashMap<String, Arc<Message>>>,
}

impl RetainedMemoryStorage {
    pub fn new() -> Self {
        Self {
            storage: Arc::new(LockFreeHashMap::new()),
        }
    }

    /// Fast topic matching without allocations
    #[inline]
    fn topic_matches_fast(topic: &str, pattern: &str) -> bool {
        // Fast path: exact match
        if topic == pattern {
            return true;
        }

        // Fast path: pattern is just "#" (matches everything)
        if pattern == "#" {
            return true;
        }

        // Use iterators to avoid allocations
        let mut topic_parts = topic.split('/');
        let mut pattern_parts = pattern.split('/');

        loop {
            match (topic_parts.next(), pattern_parts.next()) {
                (_, Some("#")) => return true,            // Multi-level wildcard
                (Some(_), Some("+")) => continue,         // Single-level wildcard
                (Some(t), Some(p)) if t == p => continue, // Exact match
                (None, None) => return true,              // Both exhausted
                _ => return false,                        // Mismatch
            }
        }
    }
}

impl Default for RetainedMemoryStorage {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait]
impl RetainedStorage for RetainedMemoryStorage {
    async fn store_retained(
        &mut self,
        topic: String,
        message: Arc<Message>,
    ) -> Result<(), MqttError> {
        let guard = self.storage.pin();
        guard.insert(topic, message);
        Ok(())
    }

    async fn get_retained(&self, topic: &str) -> Result<Option<Arc<Message>>, MqttError> {
        let guard = self.storage.pin();
        Ok(guard.get(topic).map(Arc::clone))
    }

    async fn delete_retained(&mut self, topic: &str) -> Result<(), MqttError> {
        let guard = self.storage.pin();
        guard.remove(topic);
        Ok(())
    }

    async fn get_matching(&self, pattern: &str) -> Result<Vec<(String, Arc<Message>)>, MqttError> {
        let guard = self.storage.pin();

        // Collect matching entries - no lock held during iteration
        let matching: Vec<(String, Arc<Message>)> = guard
            .iter()
            .filter(|(topic, _)| Self::topic_matches_fast(topic, pattern))
            .map(|(topic, msg)| (topic.clone(), Arc::clone(msg)))
            .collect();

        Ok(matching)
    }

    async fn clear(&mut self) -> Result<(), MqttError> {
        let guard = self.storage.pin();
        guard.clear();
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;

    #[tokio::test]
    async fn test_store_and_get_retained() {
        let mut storage = RetainedMemoryStorage::new();

        let message = Arc::new(Message {
            topic: "test/topic".to_string(),
            payload: Bytes::from("test payload"),
            qos: crate::protocol::types::QoS::AtMostOnce,
            retain: false,
        });

        storage
            .store_retained("test/topic".to_string(), Arc::clone(&message))
            .await
            .unwrap();
        let retrieved = storage.get_retained("test/topic").await.unwrap();

        assert!(retrieved.is_some());
        assert_eq!(retrieved.unwrap().payload, Bytes::from("test payload"));
    }

    #[tokio::test]
    async fn test_get_nonexistent_retained() {
        let storage = RetainedMemoryStorage::new();
        let result = storage.get_retained("nonexistent").await.unwrap();
        assert!(result.is_none());
    }

    #[tokio::test]
    async fn test_delete_retained() {
        let mut storage = RetainedMemoryStorage::new();

        let message = Arc::new(Message {
            topic: "test/topic".to_string(),
            payload: Bytes::from("test payload"),
            qos: crate::protocol::types::QoS::AtMostOnce,
            retain: false,
        });

        storage
            .store_retained("test/topic".to_string(), message)
            .await
            .unwrap();
        storage.delete_retained("test/topic").await.unwrap();

        let result = storage.get_retained("test/topic").await.unwrap();
        assert!(result.is_none());
    }

    #[tokio::test]
    async fn test_get_matching_exact() {
        let mut storage = RetainedMemoryStorage::new();

        let message = Arc::new(Message {
            topic: "test/topic".to_string(),
            payload: Bytes::from("test payload"),
            qos: crate::protocol::types::QoS::AtMostOnce,
            retain: false,
        });

        storage
            .store_retained("test/topic".to_string(), Arc::clone(&message))
            .await
            .unwrap();
        let matching = storage.get_matching("test/topic").await.unwrap();

        assert_eq!(matching.len(), 1);
        assert_eq!(matching[0].0, "test/topic");
    }

    #[tokio::test]
    async fn test_get_matching_single_wildcard() {
        let mut storage = RetainedMemoryStorage::new();

        let message1 = Arc::new(Message {
            topic: "home/kitchen/temp".to_string(),
            payload: Bytes::from("25"),
            qos: crate::protocol::types::QoS::AtMostOnce,
            retain: false,
        });

        let message2 = Arc::new(Message {
            topic: "home/bedroom/temp".to_string(),
            payload: Bytes::from("22"),
            qos: crate::protocol::types::QoS::AtMostOnce,
            retain: false,
        });

        storage
            .store_retained("home/kitchen/temp".to_string(), message1)
            .await
            .unwrap();
        storage
            .store_retained("home/bedroom/temp".to_string(), message2)
            .await
            .unwrap();

        let matching = storage.get_matching("home/+/temp").await.unwrap();
        assert_eq!(matching.len(), 2);
    }

    #[tokio::test]
    async fn test_get_matching_multi_wildcard() {
        let mut storage = RetainedMemoryStorage::new();

        let message1 = Arc::new(Message {
            topic: "home/kitchen/temp".to_string(),
            payload: Bytes::from("25"),
            qos: crate::protocol::types::QoS::AtMostOnce,
            retain: false,
        });

        let message2 = Arc::new(Message {
            topic: "home/kitchen/humidity".to_string(),
            payload: Bytes::from("60"),
            qos: crate::protocol::types::QoS::AtMostOnce,
            retain: false,
        });

        storage
            .store_retained("home/kitchen/temp".to_string(), message1)
            .await
            .unwrap();
        storage
            .store_retained("home/kitchen/humidity".to_string(), message2)
            .await
            .unwrap();

        let matching = storage.get_matching("home/#").await.unwrap();
        assert_eq!(matching.len(), 2);
    }

    #[tokio::test]
    async fn test_clear_retained() {
        let mut storage = RetainedMemoryStorage::new();

        let message = Arc::new(Message {
            topic: "test/topic".to_string(),
            payload: Bytes::from("test payload"),
            qos: crate::protocol::types::QoS::AtMostOnce,
            retain: false,
        });

        storage
            .store_retained("test/topic".to_string(), Arc::clone(&message))
            .await
            .unwrap();
        storage
            .store_retained("test/topic2".to_string(), message)
            .await
            .unwrap();

        storage.clear().await.unwrap();

        let matching = storage.get_matching("#").await.unwrap();
        assert_eq!(matching.len(), 0);
    }
}
