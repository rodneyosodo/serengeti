use crate::broker::trie::TopicTrie;
use crate::protocol::types::{ClientId, Message, QoS, Topic};
use crate::storage::RetainedStorage;
use papaya::HashMap;
use std::collections::HashMap as StdHashMap;
use std::sync::Arc;
use tokio::sync::{mpsc, RwLock};
use tracing::debug;

#[derive(Clone)]
#[allow(dead_code)]
pub struct InFlightMessage {
    pub message: Arc<Message>,
    pub qos: QoS,
}

#[derive(Clone)]
pub struct SessionState {
    pub clean_session: bool,
    pub in_flight_messages: StdHashMap<u16, InFlightMessage>,
}

impl Default for SessionState {
    fn default() -> Self {
        Self {
            clean_session: true,
            in_flight_messages: StdHashMap::new(),
        }
    }
}

#[derive(Clone)]
pub struct BrokerState {
    // Note: RwLock is used for subscriptions to allow concurrent reads
    // For even better performance, consider using Arc<ArcSwap<TopicTrie>> for lock-free reads
    // This would trade slightly stale subscription views for zero contention
    pub(crate) subscriptions: Arc<RwLock<TopicTrie>>,

    // Clients uses lock-free papaya::HashMap for best concurrent performance
    pub(crate) clients: Arc<HashMap<ClientId, mpsc::Sender<Arc<Message>>>>,

    pub(crate) retained_storage: Arc<RwLock<Box<dyn RetainedStorage + Send + Sync>>>,

    // Session state for QoS redelivery
    pub(crate) sessions: Arc<RwLock<StdHashMap<ClientId, SessionState>>>,
}

impl BrokerState {
    pub fn new() -> Self {
        Self::with_storage(Box::new(crate::storage::RetainedMemoryStorage::new()))
    }

    pub fn with_storage(storage: Box<dyn RetainedStorage + Send + Sync>) -> Self {
        Self {
            subscriptions: Arc::new(RwLock::new(TopicTrie::new())),
            clients: Arc::new(HashMap::new()),
            retained_storage: Arc::new(RwLock::new(storage)),
            sessions: Arc::new(RwLock::new(StdHashMap::new())),
        }
    }

    pub async fn register_client(&self, client_id: ClientId, sender: mpsc::Sender<Arc<Message>>) {
        let guard = self.clients.pin();

        if let Some(_old_sender) = guard.get(&client_id) {
            debug!(
                "Client ID collision detected for '{}', disconnecting old session",
                client_id
            );
            guard.remove(&client_id);
        }

        guard.insert(client_id, sender);
    }

    pub async fn unregister_client(&self, client_id: &ClientId) {
        let guard = self.clients.pin();
        guard.remove(client_id);
    }

    pub async fn add_subscription(&self, topic: Topic, client_id: ClientId) {
        let mut subscriptions = self.subscriptions.write().await;
        subscriptions.insert(&topic, client_id);
    }

    pub async fn remove_subscription(&self, topic: &Topic, client_id: &ClientId) {
        let mut subscriptions = self.subscriptions.write().await;
        subscriptions.remove(topic, client_id);
    }

    pub async fn store_retained(&self, topic: Topic, message: Arc<Message>) {
        let mut storage = self.retained_storage.write().await;
        let _ = storage.store_retained(topic, message).await;
    }

    pub async fn delete_retained(&self, topic: &Topic) {
        let mut storage = self.retained_storage.write().await;
        let _ = storage.delete_retained(topic).await;
    }

    pub async fn get_matching_retained(&self, subscription: &str) -> Vec<Arc<Message>> {
        let storage = self.retained_storage.read().await;
        match storage.get_matching(subscription).await {
            Ok(matching) => matching.into_iter().map(|(_, msg)| msg).collect(),
            Err(_) => Vec::new(),
        }
    }

    pub async fn get_client_sender(
        &self,
        client_id: &ClientId,
    ) -> Option<mpsc::Sender<Arc<Message>>> {
        let guard = self.clients.pin();
        guard.get(client_id).cloned()
    }

    pub async fn get_session_state(&self, client_id: &ClientId) -> Option<SessionState> {
        let sessions = self.sessions.read().await;
        sessions.get(client_id).cloned()
    }

    pub async fn store_session_state(&self, client_id: ClientId, session_state: SessionState) {
        let mut sessions = self.sessions.write().await;
        if session_state.clean_session {
            sessions.remove(&client_id);
        } else {
            sessions.insert(client_id, session_state);
        }
    }

    pub async fn add_in_flight_message(
        &self,
        client_id: &ClientId,
        packet_id: u16,
        message: Arc<Message>,
        qos: QoS,
    ) {
        let mut sessions = self.sessions.write().await;
        let session = sessions.entry(client_id.clone()).or_default();
        session
            .in_flight_messages
            .insert(packet_id, InFlightMessage { message, qos });
    }

    pub async fn remove_in_flight_message(&self, client_id: &ClientId, packet_id: u16) {
        let mut sessions = self.sessions.write().await;
        if let Some(session) = sessions.get_mut(client_id) {
            session.in_flight_messages.remove(&packet_id);
        }
    }
}

impl Default for BrokerState {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_broker_state_new() {
        let state = BrokerState::new();
        assert_eq!(state.clients.len(), 0);
    }

    #[test]
    fn test_broker_state_default() {
        let state = BrokerState::default();
        assert_eq!(state.clients.len(), 0);
    }

    #[test]
    fn test_session_state_default() {
        let session_state = SessionState::default();
        assert!(session_state.clean_session);
        assert_eq!(session_state.in_flight_messages.len(), 0);
    }

    #[tokio::test]
    async fn test_register_client() {
        let state = BrokerState::new();
        let (tx, _rx) = mpsc::channel(10);
        state.register_client("test_client".to_string(), tx).await;
        let guard = state.clients.pin();
        assert!(guard.get(&"test_client".to_string()).is_some());
    }

    #[tokio::test]
    async fn test_register_client_replaces_old() {
        let state = BrokerState::new();
        let (tx1, _rx1) = mpsc::channel(10);
        let (tx2, _rx2) = mpsc::channel(10);
        state.register_client("test_client".to_string(), tx1).await;
        state.register_client("test_client".to_string(), tx2).await;
        let guard = state.clients.pin();
        assert!(guard.get(&"test_client".to_string()).is_some());
    }

    #[tokio::test]
    async fn test_unregister_client() {
        let state = BrokerState::new();
        let (tx, _rx) = mpsc::channel(10);
        state.register_client("test_client".to_string(), tx).await;
        state.unregister_client(&"test_client".to_string()).await;
        let guard = state.clients.pin();
        assert!(guard.get(&"test_client".to_string()).is_none());
    }

    #[tokio::test]
    async fn test_add_subscription() {
        let state = BrokerState::new();
        state
            .add_subscription("test/topic".to_string(), "client1".to_string())
            .await;
        state
            .add_subscription("test/+".to_string(), "client2".to_string())
            .await;

        let subscriptions = state.subscriptions.read().await;
        let subscribers = subscriptions.find_matching("test/topic");
        assert_eq!(subscribers.len(), 2);
    }

    #[tokio::test]
    async fn test_remove_subscription() {
        let state = BrokerState::new();
        state
            .add_subscription("test/topic".to_string(), "client1".to_string())
            .await;
        state
            .remove_subscription(&"test/topic".to_string(), &"client1".to_string())
            .await;

        let subscriptions = state.subscriptions.read().await;
        let subscribers = subscriptions.find_matching("test/topic");
        assert_eq!(subscribers.len(), 0);
    }

    #[tokio::test]
    async fn test_get_client_sender() {
        let state = BrokerState::new();
        let (tx, _rx) = mpsc::channel(10);
        state.register_client("test_client".to_string(), tx).await;
        let sender = state.get_client_sender(&"test_client".to_string()).await;
        assert!(sender.is_some());
    }

    #[tokio::test]
    async fn test_get_client_sender_not_found() {
        let state = BrokerState::new();
        let sender = state.get_client_sender(&"nonexistent".to_string()).await;
        assert!(sender.is_none());
    }

    #[tokio::test]
    async fn test_store_retained() {
        let state = BrokerState::new();
        let message = Arc::new(Message {
            topic: "test/topic".to_string(),
            payload: bytes::Bytes::from("test"),
            qos: QoS::AtMostOnce,
            retain: true,
        });
        state
            .store_retained("test/topic".to_string(), message)
            .await;
    }

    #[tokio::test]
    async fn test_delete_retained() {
        let state = BrokerState::new();
        state.delete_retained(&"test/topic".to_string()).await;
    }

    #[tokio::test]
    async fn test_get_matching_retained() {
        let state = BrokerState::new();
        let messages = state.get_matching_retained("test/#").await;
        assert_eq!(messages.len(), 0);
    }

    #[tokio::test]
    async fn test_store_session_state_clean() {
        let state = BrokerState::new();
        let session_state = SessionState {
            clean_session: true,
            in_flight_messages: StdHashMap::new(),
        };
        state
            .store_session_state("test_client".to_string(), session_state)
            .await;

        let retrieved = state.get_session_state(&"test_client".to_string()).await;
        assert!(retrieved.is_none());
    }

    #[tokio::test]
    async fn test_store_session_state_persistent() {
        let state = BrokerState::new();
        let message = Arc::new(Message {
            topic: "test/topic".to_string(),
            payload: bytes::Bytes::from("test"),
            qos: QoS::AtLeastOnce,
            retain: false,
        });

        let msg_clone = Arc::clone(&message);

        let in_flight_messages = [(
            1,
            InFlightMessage {
                message: msg_clone,
                qos: QoS::AtLeastOnce,
            },
        )]
        .into_iter()
        .collect();

        let session_state = SessionState {
            clean_session: false,
            in_flight_messages,
        };
        state
            .store_session_state("test_client".to_string(), session_state)
            .await;

        let retrieved = state.get_session_state(&"test_client".to_string()).await;
        assert!(retrieved.is_some());
        assert_eq!(retrieved.unwrap().in_flight_messages.len(), 1);
    }

    #[tokio::test]
    async fn test_get_session_state_not_found() {
        let state = BrokerState::new();
        let retrieved = state.get_session_state(&"nonexistent".to_string()).await;
        assert!(retrieved.is_none());
    }

    #[tokio::test]
    async fn test_add_in_flight_message() {
        let state = BrokerState::new();
        let message = Arc::new(Message {
            topic: "test/topic".to_string(),
            payload: bytes::Bytes::from("test"),
            qos: QoS::AtLeastOnce,
            retain: false,
        });
        state
            .add_in_flight_message(&"test_client".to_string(), 1, message, QoS::AtLeastOnce)
            .await;

        let session = state.get_session_state(&"test_client".to_string()).await;
        assert!(session.is_some());
        assert_eq!(session.unwrap().in_flight_messages.len(), 1);
    }

    #[tokio::test]
    async fn test_remove_in_flight_message() {
        let state = BrokerState::new();
        let message = Arc::new(Message {
            topic: "test/topic".to_string(),
            payload: bytes::Bytes::from("test"),
            qos: QoS::AtLeastOnce,
            retain: false,
        });
        state
            .add_in_flight_message(&"test_client".to_string(), 1, message, QoS::AtLeastOnce)
            .await;
        state
            .remove_in_flight_message(&"test_client".to_string(), 1)
            .await;

        let session = state.get_session_state(&"test_client".to_string()).await;
        assert!(session.is_some());
        assert_eq!(session.unwrap().in_flight_messages.len(), 0);
    }

    #[tokio::test]
    async fn test_remove_in_flight_message_from_nonexistent_client() {
        let state = BrokerState::new();
        state
            .remove_in_flight_message(&"nonexistent".to_string(), 1)
            .await;
    }
}
