use crate::error::MqttError;
use crate::protocol::types::{Message, QoS};
use crate::storage::RetainedStorage;
use crate::utils::topic_matches;
use async_trait::async_trait;
use redb::{Database, ReadableDatabase, ReadableTable, TableDefinition};
use serde::{Deserialize, Serialize};
use std::path::Path;
use std::sync::Arc;
use tokio::sync::Mutex as TokioMutex;
use tracing::{debug, info};

const RETAINED_TABLE: TableDefinition<&str, Vec<u8>> = TableDefinition::new("retained_messages");

#[derive(Clone, Debug, Serialize, Deserialize)]
struct StoredMessage {
    topic: String,
    payload: Vec<u8>,
    qos: u8,
    retain: bool,
}

impl From<&Message> for StoredMessage {
    fn from(msg: &Message) -> Self {
        Self {
            topic: msg.topic.to_string(),
            payload: msg.payload.to_vec(),
            qos: msg.qos as u8,
            retain: msg.retain,
        }
    }
}

impl From<StoredMessage> for Arc<Message> {
    fn from(stored: StoredMessage) -> Self {
        use bytes::Bytes;
        Arc::new(Message {
            topic: stored.topic.into(),
            payload: Bytes::from(stored.payload),
            qos: match stored.qos {
                0 => QoS::AtMostOnce,
                1 => QoS::AtLeastOnce,
                _ => QoS::ExactlyOnce,
            },
            retain: stored.retain,
        })
    }
}

pub struct RedbStorage {
    db: Arc<TokioMutex<Database>>,
}

impl RedbStorage {
    pub fn new<P: AsRef<Path>>(path: P) -> Result<Self, MqttError> {
        let path_ref = path.as_ref();
        info!("Initializing Redb at {:?}", path_ref);
        let db = Database::create(path_ref)
            .map_err(|e| MqttError::ConfigError(format!("Failed to create redb: {}", e)))?;
        Ok(Self {
            db: Arc::new(TokioMutex::new(db)),
        })
    }
}

#[async_trait]
impl RetainedStorage for RedbStorage {
    async fn store_retained(
        &self,
        topic: Arc<str>,
        message: Arc<Message>,
    ) -> Result<(), MqttError> {
        let stored: StoredMessage = (message.as_ref()).into();
        let serialized = bincode::serde::encode_to_vec(&stored, bincode::config::standard())
            .map_err(|e| MqttError::ConfigError(format!("Failed to serialize message: {}", e)))?;

        let db = Arc::clone(&self.db);
        tokio::task::spawn_blocking(move || {
            let db = db.blocking_lock();
            let write_txn = db
                .begin_write()
                .map_err(|e| MqttError::ConfigError(format!("Failed to begin write: {}", e)))?;

            {
                let mut table = write_txn
                    .open_table(RETAINED_TABLE)
                    .map_err(|e| MqttError::ConfigError(format!("Failed to open table: {}", e)))?;

                table
                    .insert(topic.as_ref(), serialized)
                    .map_err(|e| MqttError::ConfigError(format!("Failed to insert: {}", e)))?;
            }

            write_txn
                .commit()
                .map_err(|e| MqttError::ConfigError(format!("Failed to commit: {}", e)))?;

            debug!("Stored retained message for topic: {}", topic);
            Ok(())
        })
        .await
        .map_err(|e| MqttError::Io(std::io::Error::other(e)))?
    }

    async fn get_retained(&self, topic: &str) -> Result<Option<Arc<Message>>, MqttError> {
        let topic = topic.to_string();
        let db = Arc::clone(&self.db);
        tokio::task::spawn_blocking(move || {
            let db = db.blocking_lock();
            let read_txn = db
                .begin_read()
                .map_err(|e| MqttError::ConfigError(format!("Failed to begin read: {}", e)))?;

            let table = read_txn
                .open_table(RETAINED_TABLE)
                .map_err(|e| MqttError::ConfigError(format!("Failed to open table: {}", e)))?;

            match table
                .get(&*topic)
                .map_err(|e| MqttError::ConfigError(format!("Failed to get: {}", e)))?
            {
                Some(value) => {
                    let (stored, _): (StoredMessage, usize) =
                        bincode::serde::decode_from_slice::<StoredMessage, _>(
                            &value.value(),
                            bincode::config::standard(),
                        )
                        .map_err(|e| {
                            MqttError::ConfigError(format!("Failed to deserialize message: {}", e))
                        })?;
                    let message: Arc<Message> = stored.into();
                    debug!("Retrieved retained message for topic: {}", topic);
                    Ok(Some(message))
                }
                None => Ok(None),
            }
        })
        .await
        .map_err(|e| MqttError::Io(std::io::Error::other(e)))?
    }

    async fn delete_retained(&self, topic: &str) -> Result<(), MqttError> {
        let topic = topic.to_string();
        let db = Arc::clone(&self.db);
        tokio::task::spawn_blocking(move || {
            let db = db.blocking_lock();
            let write_txn = db
                .begin_write()
                .map_err(|e| MqttError::ConfigError(format!("Failed to begin write: {}", e)))?;

            {
                let mut table = write_txn
                    .open_table(RETAINED_TABLE)
                    .map_err(|e| MqttError::ConfigError(format!("Failed to open table: {}", e)))?;

                table
                    .remove(topic.as_str())
                    .map_err(|e| MqttError::ConfigError(format!("Failed to delete: {}", e)))?;
            }

            write_txn
                .commit()
                .map_err(|e| MqttError::ConfigError(format!("Failed to commit: {}", e)))?;

            debug!("Deleted retained message for topic: {}", topic);
            Ok(())
        })
        .await
        .map_err(|e| MqttError::Io(std::io::Error::other(e)))?
    }

    async fn get_matching(
        &self,
        pattern: &str,
    ) -> Result<Vec<(Arc<str>, Arc<Message>)>, MqttError> {
        let pattern = pattern.to_string();
        let db = Arc::clone(&self.db);
        tokio::task::spawn_blocking(move || {
            let db = db.blocking_lock();
            let read_txn = db
                .begin_read()
                .map_err(|e| MqttError::ConfigError(format!("Failed to begin read: {}", e)))?;

            let table = read_txn
                .open_table(RETAINED_TABLE)
                .map_err(|e| MqttError::ConfigError(format!("Failed to open table: {}", e)))?;

            // Fast path: a filter without wildcards is an exact key lookup,
            // not a full-table scan with a decode per row.
            if !crate::utils::has_wildcards(&pattern) {
                return match table
                    .get(pattern.as_str())
                    .map_err(|e| MqttError::ConfigError(format!("Failed to get: {}", e)))?
                {
                    Some(value) => {
                        let (stored, _): (StoredMessage, usize) =
                            bincode::serde::decode_from_slice::<StoredMessage, _>(
                                &value.value(),
                                bincode::config::standard(),
                            )
                            .map_err(|e| {
                                MqttError::ConfigError(format!(
                                    "Failed to deserialize message: {}",
                                    e
                                ))
                            })?;
                        let message: Arc<Message> = stored.into();
                        Ok(vec![(Arc::from(pattern.as_str()), message)])
                    }
                    None => Ok(Vec::new()),
                };
            }

            let mut messages = Vec::new();

            let iter = table
                .iter()
                .map_err(|e| MqttError::ConfigError(format!("Failed to iterate: {}", e)))?;

            for result in iter {
                let (topic_key, value_accessor) = result
                    .map_err(|e| MqttError::ConfigError(format!("Failed to get item: {}", e)))?;
                let topic = topic_key.value().to_string();
                let value_bytes = value_accessor.value();

                if topic_matches(&topic, &pattern) {
                    let (stored, _): (StoredMessage, usize) =
                        bincode::serde::decode_from_slice::<StoredMessage, _>(
                            &value_bytes,
                            bincode::config::standard(),
                        )
                        .map_err(|e| {
                            MqttError::ConfigError(format!("Failed to deserialize message: {}", e))
                        })?;
                    let message: Arc<Message> = stored.into();
                    messages.push((Arc::from(topic), message));
                }
            }

            debug!(
                "Found {} retained messages matching pattern: {}",
                messages.len(),
                pattern
            );
            Ok(messages)
        })
        .await
        .map_err(|e| MqttError::Io(std::io::Error::other(e)))?
    }

    async fn clear(&self) -> Result<(), MqttError> {
        let db = Arc::clone(&self.db);
        tokio::task::spawn_blocking(move || {
            let db = db.blocking_lock();
            let write_txn = db
                .begin_write()
                .map_err(|e| MqttError::ConfigError(format!("Failed to begin write: {}", e)))?;

            {
                let mut table = write_txn
                    .open_table(RETAINED_TABLE)
                    .map_err(|e| MqttError::ConfigError(format!("Failed to open table: {}", e)))?;

                let keys: Vec<String> = {
                    let iter = table
                        .iter()
                        .map_err(|e| MqttError::ConfigError(format!("Failed to iterate: {}", e)))?;

                    let mut keys = Vec::new();
                    for result in iter {
                        let (topic_key, _) = result.map_err(|e| {
                            MqttError::ConfigError(format!("Failed to get item: {}", e))
                        })?;
                        keys.push(topic_key.value().to_string());
                    }
                    keys
                };

                for key in keys {
                    table
                        .remove(key.as_str())
                        .map_err(|e| MqttError::ConfigError(format!("Failed to delete: {}", e)))?;
                }
            }

            write_txn
                .commit()
                .map_err(|e| MqttError::ConfigError(format!("Failed to commit: {}", e)))?;

            info!("Cleared all retained messages from redb");
            Ok(())
        })
        .await
        .map_err(|e| MqttError::Io(std::io::Error::other(e)))?
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;
    use tempfile::tempdir;

    #[tokio::test]
    async fn test_store_and_retrieve_retained() {
        let temp_dir = tempdir().unwrap();
        let path = temp_dir.path();
        let db_path = path.join("test.redb");

        let storage = RedbStorage::new(db_path).unwrap();

        let message = Arc::new(Message {
            topic: Arc::from("test/topic"),
            payload: Bytes::from_static(b"test data"),
            qos: crate::protocol::types::QoS::AtLeastOnce,
            retain: true,
        });

        storage
            .store_retained(Arc::from("test/topic"), Arc::clone(&message))
            .await
            .unwrap();

        let retrieved = storage.get_retained("test/topic").await.unwrap();
        assert!(retrieved.is_some());
        let retrieved_msg = retrieved.unwrap();
        assert_eq!(retrieved_msg.topic, message.topic);
        assert_eq!(retrieved_msg.payload, message.payload);
    }

    #[tokio::test]
    async fn test_get_matching_wildcard() {
        let temp_dir = tempdir().unwrap();
        let path = temp_dir.path();
        let db_path = path.join("test.redb");

        let storage = RedbStorage::new(db_path).unwrap();

        storage
            .store_retained(
                Arc::from("sensors/temp"),
                Arc::new(Message {
                    topic: Arc::from("sensors/temp"),
                    payload: Bytes::from_static(b"25"),
                    qos: crate::protocol::types::QoS::AtLeastOnce,
                    retain: true,
                }),
            )
            .await
            .unwrap();

        storage
            .store_retained(
                Arc::from("sensors/humidity"),
                Arc::new(Message {
                    topic: Arc::from("sensors/humidity"),
                    payload: Bytes::from_static(b"60"),
                    qos: crate::protocol::types::QoS::AtLeastOnce,
                    retain: true,
                }),
            )
            .await
            .unwrap();

        let matching = storage.get_matching("sensors/#").await.unwrap();
        assert_eq!(matching.len(), 2);
    }

    #[tokio::test]
    async fn test_persistence_across_restarts() {
        let temp_dir = tempdir().unwrap();
        let path = temp_dir.path();
        let db_path = path.join("test.redb");

        {
            let storage = RedbStorage::new(&db_path).unwrap();

            storage
                .store_retained(
                    Arc::from("test/persist"),
                    Arc::new(Message {
                        topic: Arc::from("test/persist"),
                        payload: Bytes::from_static(b"persistent data"),
                        qos: crate::protocol::types::QoS::AtLeastOnce,
                        retain: true,
                    }),
                )
                .await
                .unwrap();
        }

        let storage = RedbStorage::new(&db_path).unwrap();

        let result = storage.get_retained("test/persist").await.unwrap();
        assert!(result.is_some());

        let message = result.unwrap();
        assert_eq!(message.topic.as_ref(), "test/persist");
        assert_eq!(message.payload, Bytes::from_static(b"persistent data"));
    }

    #[tokio::test]
    async fn test_delete_retained() {
        let temp_dir = tempdir().unwrap();
        let path = temp_dir.path();
        let db_path = path.join("test.redb");

        let storage = RedbStorage::new(db_path).unwrap();

        storage
            .store_retained(
                Arc::from("test/topic"),
                Arc::new(Message {
                    topic: Arc::from("test/topic"),
                    payload: Bytes::from_static(b"test"),
                    qos: crate::protocol::types::QoS::AtLeastOnce,
                    retain: true,
                }),
            )
            .await
            .unwrap();

        let result = storage.get_retained("test/topic").await.unwrap();
        assert!(result.is_some());

        storage.delete_retained("test/topic").await.unwrap();

        let result = storage.get_retained("test/topic").await.unwrap();
        assert!(result.is_none());
    }

    #[tokio::test]
    async fn test_clear_retained() {
        let temp_dir = tempdir().unwrap();
        let path = temp_dir.path();
        let db_path = path.join("test.redb");

        let storage = RedbStorage::new(db_path).unwrap();

        storage
            .store_retained(
                Arc::from("test/topic"),
                Arc::new(Message {
                    topic: Arc::from("test/topic"),
                    payload: Bytes::from_static(b"test"),
                    qos: crate::protocol::types::QoS::AtLeastOnce,
                    retain: true,
                }),
            )
            .await
            .unwrap();

        storage
            .store_retained(
                Arc::from("test/topic2"),
                Arc::new(Message {
                    topic: Arc::from("test/topic2"),
                    payload: Bytes::from_static(b"test2"),
                    qos: crate::protocol::types::QoS::AtLeastOnce,
                    retain: true,
                }),
            )
            .await
            .unwrap();

        let matching = storage.get_matching("#").await.unwrap();
        assert_eq!(matching.len(), 2);

        storage.clear().await.unwrap();

        let matching = storage.get_matching("#").await.unwrap();
        assert_eq!(matching.len(), 0);
    }
}
