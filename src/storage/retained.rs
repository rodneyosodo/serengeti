//! In-memory retained-message storage.

use crate::error::MqttError;
use crate::protocol::properties::PublishProperties;
use crate::protocol::types::{Message, QoS};
use crate::storage::RetainedStorage;
use async_trait::async_trait;
use bytes::Bytes;
use papaya::HashMap as LockFreeHashMap;
use std::sync::Arc;

/// A retained message without its topic (the map key holds it).
///
/// Kept small on purpose: a full `Message` carries ~144 B of MQTT 5.0
/// properties inline, which nearly every retained message leaves empty,
/// so they are boxed only when present.
struct RetainedEntry {
    payload: Bytes,
    properties: Option<Box<PublishProperties>>,
    published_at_ms: u64,
    qos: QoS,
    retain: bool,
}

impl RetainedEntry {
    fn new(message: &Message) -> Self {
        let properties = (message.properties != PublishProperties::default())
            .then(|| Box::new(message.properties.clone()));
        Self {
            // The decoded payload is a view into the connection's read
            // buffer; retaining that view would pin the whole buffer for as
            // long as the message is retained. Copy it into an exact-size
            // allocation instead.
            payload: Bytes::copy_from_slice(&message.payload),
            properties,
            published_at_ms: message.published_at_ms,
            qos: message.qos,
            retain: message.retain,
        }
    }

    fn to_message(&self, topic: &Arc<str>) -> Arc<Message> {
        Arc::new(Message {
            topic: Arc::clone(topic),
            payload: self.payload.clone(),
            qos: self.qos,
            retain: self.retain,
            properties: self.properties.as_deref().cloned().unwrap_or_default(),
            published_at_ms: self.published_at_ms,
        })
    }
}

/// Lock-free, in-memory retained-message store.
///
/// Retained messages do not survive a broker restart. Use [`RedbStorage`] for
/// persistence on native targets.
///
/// [`RedbStorage`]: crate::storage::RedbStorage
pub struct RetainedMemoryStorage {
    // Lock-free concurrent hashmap for fast concurrent reads.
    storage: Arc<LockFreeHashMap<Arc<str>, RetainedEntry>>,
}

impl RetainedMemoryStorage {
    /// Create an empty in-memory retained-message store.
    pub fn new() -> Self {
        Self {
            storage: Arc::new(LockFreeHashMap::new()),
        }
    }

    /// Fast topic matching without allocations
    #[inline]
    fn topic_matches_fast(topic: &str, pattern: &str) -> bool {
        // `$` topics are only matched by filters beginning with `$`.
        if topic.starts_with('$') && pattern.starts_with(['+', '#']) {
            return false;
        }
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
        guard.insert(topic, RetainedEntry::new(&message));
        Ok(())
    }

    async fn get_retained(&self, topic: &str) -> Result<Option<Arc<Message>>, MqttError> {
        let guard = self.storage.pin();
        Ok(guard
            .get_key_value(topic)
            .map(|(topic, entry)| entry.to_message(topic)))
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
            return Ok(match guard.get_key_value(pattern) {
                Some((topic, entry)) => vec![(Arc::clone(topic), entry.to_message(topic))],
                None => Vec::new(),
            });
        }

        // Collect matching entries - no lock held during iteration
        let matching: Vec<(Arc<str>, Arc<Message>)> = guard
            .iter()
            .filter(|(topic, _)| Self::topic_matches_fast(topic, pattern))
            .map(|(topic, entry)| (Arc::clone(topic), entry.to_message(topic)))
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
            properties: Default::default(),
            published_at_ms: 0,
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
    async fn retained_round_trip_keeps_properties_and_metadata() {
        let storage = RetainedMemoryStorage::new();
        let properties = PublishProperties {
            content_type: Some("text/plain".into()),
            message_expiry_interval: Some(60),
            ..Default::default()
        };
        let message = Arc::new(Message {
            topic: Arc::from("a/b"),
            payload: Bytes::from_static(b"hello"),
            qos: QoS::AtLeastOnce,
            retain: true,
            properties: properties.clone(),
            published_at_ms: 1234,
        });
        storage
            .store_retained(Arc::from("a/b"), message)
            .await
            .unwrap();

        let got = storage.get_retained("a/b").await.unwrap().unwrap();
        assert_eq!(got.topic.as_ref(), "a/b");
        assert_eq!(got.payload, Bytes::from_static(b"hello"));
        assert_eq!(got.qos, QoS::AtLeastOnce);
        assert!(got.retain);
        assert_eq!(got.properties, properties);
        assert_eq!(got.published_at_ms, 1234);

        let matched = storage.get_matching("a/+").await.unwrap();
        assert_eq!(matched.len(), 1);
        assert_eq!(matched[0].1.properties, properties);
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
            properties: Default::default(),
            published_at_ms: 0,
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
    async fn test_get_matching_exact() {
        let storage = RetainedMemoryStorage::new();

        let message = Arc::new(Message {
            topic: Arc::from("test/topic"),
            payload: Bytes::from("test payload"),
            qos: crate::protocol::types::QoS::AtMostOnce,
            retain: false,
            properties: Default::default(),
            published_at_ms: 0,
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
            properties: Default::default(),
            published_at_ms: 0,
        });

        let message2 = Arc::new(Message {
            topic: Arc::from("home/bedroom/temp"),
            payload: Bytes::from("22"),
            qos: crate::protocol::types::QoS::AtMostOnce,
            retain: false,
            properties: Default::default(),
            published_at_ms: 0,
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
            properties: Default::default(),
            published_at_ms: 0,
        });

        let message2 = Arc::new(Message {
            topic: Arc::from("home/kitchen/humidity"),
            payload: Bytes::from("60"),
            qos: crate::protocol::types::QoS::AtMostOnce,
            retain: false,
            properties: Default::default(),
            published_at_ms: 0,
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
            properties: Default::default(),
            published_at_ms: 0,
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
