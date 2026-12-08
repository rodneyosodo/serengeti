use crate::broker::trie::TopicTrie;
use crate::protocol::types::{ClientId, Message, QoS, Topic};
use crate::storage::RetainedStorage;
use papaya::HashMap;
use std::collections::HashMap as StdHashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use tokio::sync::{RwLock, mpsc};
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

    // Lock-free retained storage - no RwLock needed since the trait uses &self
    pub(crate) retained_storage: Arc<dyn RetainedStorage + Send + Sync>,

    // Session state for QoS redelivery
    pub(crate) sessions: Arc<RwLock<StdHashMap<ClientId, SessionState>>>,

    // Number of active subscriptions per client. Used to decide whether a
    // connection can be parked and to restore persistent subscriptions.
    subscription_counts: Arc<HashMap<ClientId, usize>>,

    // Generation of the connection that currently owns each client ID.
    // Every CONNECT claims a fresh generation; a parked session may only
    // resume/register/clean up while its generation is still current, so a
    // stale parked entry cannot evict or clean up a newer connection that
    // took over the same client ID.
    client_generations: Arc<Mutex<StdHashMap<ClientId, u64>>>,
    next_client_generation: Arc<AtomicU64>,
}

impl BrokerState {
    pub fn new() -> Self {
        Self::with_storage(Arc::new(crate::storage::RetainedMemoryStorage::new()))
    }

    pub fn with_storage(storage: Arc<dyn RetainedStorage + Send + Sync>) -> Self {
        Self {
            subscriptions: Arc::new(RwLock::new(TopicTrie::new())),
            clients: Arc::new(HashMap::new()),
            retained_storage: storage,
            sessions: Arc::new(RwLock::new(StdHashMap::new())),
            subscription_counts: Arc::new(HashMap::new()),
            client_generations: Arc::new(Mutex::new(StdHashMap::new())),
            next_client_generation: Arc::new(AtomicU64::new(1)),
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

    /// Remove a client only if it still owns the queue for this session.
    /// A newer connection with the same client ID may already have replaced
    /// it; in that case this (older) session must not unregister the newcomer.
    /// Returns `true` only when this session's own sender was removed, i.e.
    /// the session still owned the client ID.
    pub async fn unregister_client(
        &self,
        client_id: &ClientId,
        sender: &mpsc::Sender<Arc<Message>>,
    ) -> bool {
        let guard = self.clients.pin();
        guard
            .remove_if(client_id, |_, current| current.same_channel(sender))
            .is_ok_and(|removed| removed.is_some())
    }

    /// Claim the next generation for `client_id`, making it the generation
    /// of the current owner. Any parked entry carrying an older generation
    /// for this ID is stale from this point on.
    pub fn claim_client_generation(&self, client_id: &ClientId) -> u64 {
        let generation = self.next_client_generation.fetch_add(1, Ordering::SeqCst);
        let mut generations = match self.client_generations.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        };
        generations.insert(client_id.clone(), generation);
        generation
    }

    /// Whether `generation` is still the current owner generation for
    /// `client_id`. Generation 0 is never current.
    pub fn client_generation_is_current(&self, client_id: &str, generation: u64) -> bool {
        if generation == 0 {
            return false;
        }
        let generations = match self.client_generations.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        };
        generations.get(client_id).copied() == Some(generation)
    }

    pub async fn add_subscription(&self, topic: Topic, client_id: ClientId) -> bool {
        // Hold the subscriptions write lock across the trie update and the
        // count update so the two cannot diverge under a concurrent
        // same-client-ID takeover interleaving.
        let mut subscriptions = self.subscriptions.write().await;
        let added = subscriptions.insert(&topic, &client_id);
        if added {
            let counts = self.subscription_counts.pin();
            let count = counts.get(&client_id).copied().unwrap_or(0) + 1;
            counts.insert(client_id, count);
        }
        drop(subscriptions);
        added
    }

    pub async fn remove_subscription(&self, topic: &Topic, client_id: &ClientId) -> bool {
        let mut subscriptions = self.subscriptions.write().await;
        let removed = subscriptions.remove(topic, client_id);
        if removed {
            let counts = self.subscription_counts.pin();
            let count = counts.get(client_id).copied().unwrap_or(0);
            if count <= 1 {
                counts.remove(client_id);
            } else {
                counts.insert(client_id.clone(), count - 1);
            }
        }
        drop(subscriptions);
        removed
    }

    pub fn subscription_count(&self, client_id: &str) -> usize {
        self.subscription_counts
            .pin()
            .get(client_id)
            .copied()
            .unwrap_or(0)
    }

    /// Remove every subscription for a client. Called when a clean session
    /// disconnects or is taken over by a new clean connection.
    pub async fn remove_client_subscriptions(&self, client_id: &ClientId) {
        // Check the count, remove trie entries and clear the count while
        // holding the write lock, so a concurrent add cannot slip in between
        // the trie clear and the count removal and be stranded in the trie.
        let mut subscriptions = self.subscriptions.write().await;
        if self.subscription_count(client_id) == 0 {
            return;
        }
        subscriptions.remove_all(client_id);
        self.subscription_counts.pin().remove(client_id);
        drop(subscriptions);
    }

    pub async fn store_retained(&self, topic: Arc<str>, message: Arc<Message>) {
        let _ = self.retained_storage.store_retained(topic, message).await;
    }

    pub async fn delete_retained(&self, topic: &str) {
        let _ = self.retained_storage.delete_retained(topic).await;
    }

    pub async fn get_matching_retained(&self, subscription: &str) -> Vec<Arc<Message>> {
        match self.retained_storage.get_matching(subscription).await {
            Ok(matching) => matching.into_iter().map(|(_, msg)| msg).collect(),
            Err(_) => Vec::new(),
        }
    }

    pub async fn get_client_sender(&self, client_id: &str) -> Option<mpsc::Sender<Arc<Message>>> {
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
        state
            .register_client("test_client".to_string(), tx.clone())
            .await;
        state
            .unregister_client(&"test_client".to_string(), &tx)
            .await;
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
        let sender = state.get_client_sender("test_client").await;
        assert!(sender.is_some());
    }

    #[tokio::test]
    async fn test_get_client_sender_not_found() {
        let state = BrokerState::new();
        let sender = state.get_client_sender("nonexistent").await;
        assert!(sender.is_none());
    }

    #[tokio::test]
    async fn test_store_retained() {
        let state = BrokerState::new();
        let message = Arc::new(Message {
            topic: Arc::from("test/topic"),
            payload: bytes::Bytes::from("test"),
            qos: QoS::AtMostOnce,
            retain: true,
        });
        state.store_retained(Arc::from("test/topic"), message).await;
    }

    #[tokio::test]
    async fn test_delete_retained() {
        let state = BrokerState::new();
        state.delete_retained("test/topic").await;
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
            topic: Arc::from("test/topic"),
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
            topic: Arc::from("test/topic"),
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
            topic: Arc::from("test/topic"),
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
    #[tokio::test]
    async fn test_subscription_counts_and_remove_all() {
        let state = BrokerState::new();
        let client = "client1".to_string();
        assert!(
            state
                .add_subscription("a/b".to_string(), client.clone())
                .await
        );
        assert!(
            state
                .add_subscription("a/c".to_string(), client.clone())
                .await
        );
        assert!(
            !state
                .add_subscription("a/b".to_string(), client.clone())
                .await
        );
        assert_eq!(state.subscription_count("client1"), 2);

        assert!(state.remove_subscription(&"a/b".to_string(), &client).await);
        assert_eq!(state.subscription_count("client1"), 1);

        state.remove_client_subscriptions(&client).await;
        assert_eq!(state.subscription_count("client1"), 0);
        let subscriptions = state.subscriptions.read().await;
        assert!(subscriptions.find_matching("a/c").is_empty());
    }

    #[tokio::test]
    async fn test_unregister_client_reports_ownership() {
        let state = BrokerState::new();
        let client = "test_client".to_string();
        let (tx1, _rx1) = mpsc::channel(10);
        let (tx2, _rx2) = mpsc::channel(10);
        state.register_client(client.clone(), tx1.clone()).await;
        // A newer connection replaces the sender: unregistering the old
        // sender must report `false` and leave the new registration intact.
        state.register_client(client.clone(), tx2.clone()).await;
        assert!(!state.unregister_client(&client, &tx1).await);
        assert!(state.get_client_sender(&client).await.is_some());

        assert!(state.unregister_client(&client, &tx2).await);
        assert!(state.get_client_sender(&client).await.is_none());
    }

    #[test]
    fn test_client_generation_claim_supersedes_previous() {
        let state = BrokerState::new();
        let first = state.claim_client_generation(&"client1".to_string());
        assert!(state.client_generation_is_current("client1", first));

        let second = state.claim_client_generation(&"client1".to_string());
        assert_ne!(first, second);
        assert!(!state.client_generation_is_current("client1", first));
        assert!(state.client_generation_is_current("client1", second));

        // Generation 0 never owns an ID, and unknown IDs have no owner.
        assert!(!state.client_generation_is_current("client1", 0));
        assert!(!state.client_generation_is_current("unknown", second));
    }
}
