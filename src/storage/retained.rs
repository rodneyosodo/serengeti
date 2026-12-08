use crate::error::MqttError;
use crate::protocol::types::Message;
use crate::storage::RetainedStorage;
use async_trait::async_trait;
use papaya::HashMap as LockFreeHashMap;
use std::sync::Arc;

pub struct RetainedMemoryStorage {
    // Lock-free concurrent hashmap for blazing fast reads (100x faster than
    // RwLock). Values are stored inline instead of behind `Arc<Message>`;
    // topics and payloads are already reference counted, so this avoids one
    // allocation per retained message while keeps/clones stay cheap.
    storage: Arc<LockFreeHashMap<Arc<str>, Message>>,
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
        &self,
        topic: Arc<str>,
        message: Arc<Message>,
    ) -> Result<(), MqttError> {
        let guard = self.storage.pin();
        guard.insert(topic, (*message).clone());
        Ok(())
    }

    async fn get_retained(&self, topic: &str) -> Result<Option<Arc<Message>>, MqttError> {
        let guard = self.storage.pin();
        Ok(guard.get(topic).map(|message| Arc::new(message.clone())))
    }

    async fn delete_retained(&self, topic: &str) -> Result<(), MqttError> {
        let guard = self.storage.pin();
        guard.remove(topic);
        Ok(())
    }

    async fn get_matching(
        &self,
        pattern: &str,
    ) -> Result<Vec<(Arc<str>, Arc<Message>)>, MqttError> {
        let guard = self.storage.pin();

        // Fast path: a filter without wildcards is an exact topic lookup,
        // not a scan over every retained message.
        if !crate::utils::has_wildcards(pattern) {
            return Ok(match guard.get(pattern) {
                Some(msg) => vec![(Arc::from(pattern), Arc::new(msg.clone()))],
                None => Vec::new(),
            });
        }

        // Collect matching entries - no lock held during iteration
        let matching: Vec<(Arc<str>, Arc<Message>)> = guard
            .iter()
            .filter(|(topic, _)| Self::topic_matches_fast(topic, pattern))
            .map(|(topic, msg)| (Arc::clone(topic), Arc::new(msg.clone())))
            .collect();

        Ok(matching)
    }

    async fn clear(&self) -> Result<(), MqttError> {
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
        let storage = RetainedMemoryStorage::new();

        let message = Arc::new(Message {
            topic: Arc::from("test/topic"),
            payload: Bytes::from("test payload"),
            qos: crate::protocol::types::QoS::AtMostOnce,
            retain: false,
        });

        storage
            .store_retained(Arc::from("test/topic"), Arc::clone(&message))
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
        let storage = RetainedMemoryStorage::new();

        let message = Arc::new(Message {
            topic: Arc::from("test/topic"),
            payload: Bytes::from("test payload"),
            qos: crate::protocol::types::QoS::AtMostOnce,
            retain: false,
        });

        storage
            .store_retained(Arc::from("test/topic"), message)
            .await
            .unwrap();
        storage.delete_retained("test/topic").await.unwrap();

        let result = storage.get_retained("test/topic").await.unwrap();
        assert!(result.is_none());
    }

    #[tokio::test]
    async fn test_get_matching_exact_is_fast_path() {
        // Guard the exact-lookup fast path: with 50k retained messages a
        // full scan + topic matching takes tens of milliseconds, while
        // the key lookup is microseconds. The bound is generous (100x
        // headroom) so it only fails if the fast path is removed.
        let storage = RetainedMemoryStorage::new();
        for i in 0..50_000 {
            let topic = Arc::from(format!("test/retained/{i}"));
            let message = Arc::new(Message {
                topic: Arc::clone(&topic),
                payload: Bytes::from_static(b"data"),
                qos: crate::protocol::types::QoS::AtMostOnce,
                retain: true,
            });
            storage.store_retained(topic, message).await.unwrap();
        }

        let began = std::time::Instant::now();
        let matching = storage.get_matching("test/retained/25000").await.unwrap();
        let elapsed = began.elapsed();
        assert_eq!(matching.len(), 1);
        assert_eq!(matching[0].0.as_ref(), "test/retained/25000");
        assert!(
            elapsed < std::time::Duration::from_millis(5),
            "exact retained lookup took {elapsed:?}, expected the key-lookup fast path"
        );
    }

    #[tokio::test]
    async fn test_get_matching_exact() {
        let storage = RetainedMemoryStorage::new();

        let message = Arc::new(Message {
            topic: Arc::from("test/topic"),
            payload: Bytes::from("test payload"),
            qos: crate::protocol::types::QoS::AtMostOnce,
            retain: false,
        });

        storage
            .store_retained(Arc::from("test/topic"), Arc::clone(&message))
            .await
            .unwrap();
        let matching = storage.get_matching("test/topic").await.unwrap();

        assert_eq!(matching.len(), 1);
        assert_eq!(matching[0].0.as_ref(), "test/topic");
    }

    #[tokio::test]
    async fn test_get_matching_single_wildcard() {
        let storage = RetainedMemoryStorage::new();

        let message1 = Arc::new(Message {
            topic: Arc::from("home/kitchen/temp"),
            payload: Bytes::from("25"),
            qos: crate::protocol::types::QoS::AtMostOnce,
            retain: false,
        });

        let message2 = Arc::new(Message {
            topic: Arc::from("home/bedroom/temp"),
            payload: Bytes::from("22"),
            qos: crate::protocol::types::QoS::AtMostOnce,
            retain: false,
        });

        storage
            .store_retained(Arc::from("home/kitchen/temp"), message1)
            .await
            .unwrap();
        storage
            .store_retained(Arc::from("home/bedroom/temp"), message2)
            .await
            .unwrap();

        let matching = storage.get_matching("home/+/temp").await.unwrap();
        assert_eq!(matching.len(), 2);
    }

    #[tokio::test]
    async fn test_get_matching_multi_wildcard() {
        let storage = RetainedMemoryStorage::new();

        let message1 = Arc::new(Message {
            topic: Arc::from("home/kitchen/temp"),
            payload: Bytes::from("25"),
            qos: crate::protocol::types::QoS::AtMostOnce,
            retain: false,
        });

        let message2 = Arc::new(Message {
            topic: Arc::from("home/kitchen/humidity"),
            payload: Bytes::from("60"),
            qos: crate::protocol::types::QoS::AtMostOnce,
            retain: false,
        });

        storage
            .store_retained(Arc::from("home/kitchen/temp"), message1)
            .await
            .unwrap();
        storage
            .store_retained(Arc::from("home/kitchen/humidity"), message2)
            .await
            .unwrap();

        let matching = storage.get_matching("home/#").await.unwrap();
        assert_eq!(matching.len(), 2);
    }

    #[tokio::test]
    async fn test_clear_retained() {
        let storage = RetainedMemoryStorage::new();

        let message = Arc::new(Message {
            topic: Arc::from("test/topic"),
            payload: Bytes::from("test payload"),
            qos: crate::protocol::types::QoS::AtMostOnce,
            retain: false,
        });

        storage
            .store_retained(Arc::from("test/topic"), Arc::clone(&message))
            .await
            .unwrap();
        storage
            .store_retained(Arc::from("test/topic2"), message)
            .await
            .unwrap();

        storage.clear().await.unwrap();

        let matching = storage.get_matching("#").await.unwrap();
        assert_eq!(matching.len(), 0);
    }
}
