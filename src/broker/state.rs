use crate::broker::trie::{SubscriberId, TopicTrie};
use crate::protocol::types::{ClientId, Message, QoS, Topic};
use crate::storage::RetainedStorage;
use papaya::HashMap;
use std::collections::HashMap as StdHashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use tokio::sync::mpsc;
use tracing::debug;

/// Acquire a read guard, recovering from poisoning: the guarded maps stay
/// structurally valid if a holder panics, and the broker must not wedge.
fn rw_read<T>(lock: &RwLock<T>) -> std::sync::RwLockReadGuard<'_, T> {
    lock.read().unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// Acquire a write guard, recovering from poisoning (see `rw_read`).
fn rw_write<T>(lock: &RwLock<T>) -> std::sync::RwLockWriteGuard<'_, T> {
    lock.write()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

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
    // A std RwLock (not Tokio's): every critical section here is purely
    // synchronous and short, so an async lock would only add future and
    // semaphore overhead on the publish hot path. Concurrent readers let
    // publishers match topics in parallel.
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

    pub fn register_client(&self, client_id: ClientId, sender: mpsc::Sender<Arc<Message>>) {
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
    pub fn unregister_client(
        &self,
        client_id: &ClientId,
        sender: &mpsc::Sender<Arc<Message>>,
    ) -> bool {
        let guard = self.clients.pin();
        guard
            .remove_if(client_id, |_, current| current.same_channel(sender))
            .is_ok_and(|removed| removed.is_some())
    }

    /// Lock ordering for ownership-sensitive operations (deadlock-free by
    /// construction): `subscriptions` -> `sessions` -> `client_generations`
    /// mutex -> `clients` map. Generation-conditional mutations hold the
    /// subscriptions write lock across the ownership check and the state
    /// mutation, and claiming a generation holds the subscriptions read
    /// lock, so a claim cannot interleave between another operation's
    /// check and its mutation.
    fn lock_generations(&self) -> std::sync::MutexGuard<'_, StdHashMap<ClientId, u64>> {
        match self.client_generations.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        }
    }

    /// Claim the next generation for `client_id`, making it the generation
    /// of the current owner. Any parked entry carrying an older generation
    /// for this ID is stale from this point on.
    pub fn claim_client_generation(&self, client_id: &ClientId) -> u64 {
        // Read lock excludes conditional writers (remove/store-if-current),
        // which hold the write lock across check+mutation.
        let _subscriptions = rw_read(&self.subscriptions);
        let generation = self.next_client_generation.fetch_add(1, Ordering::SeqCst);
        let mut generations = self.lock_generations();
        generations.insert(client_id.clone(), generation);
        generation
    }

    /// Release the generation entry for `client_id`, but only if it still
    /// holds `generation`. Called on terminal paths (disconnect cleanup,
    /// parked expiry) so the map stays bounded by live client IDs, while a
    /// stale cleanup cannot reclaim a newer connection's entry.
    pub fn release_client_generation(&self, client_id: &ClientId, generation: u64) {
        let mut generations = self.lock_generations();
        if generations.get(client_id).copied() == Some(generation) {
            generations.remove(client_id);
        }
    }

    /// Register `sender` only if `generation` is still the current owner
    /// generation for `client_id`. The check and the sender replacement
    /// happen under the same lock acquisition that claims use, so a stale
    /// resume cannot evict a newer connection's sender. Returns whether
    /// the sender was registered.
    pub fn register_client_with_generation(
        &self,
        client_id: ClientId,
        sender: mpsc::Sender<Arc<Message>>,
        generation: u64,
    ) -> bool {
        // Hold the generations lock across check + insert: claims take the
        // same lock, so no claim can slip between the two.
        let generations = self.lock_generations();
        if generation == 0 || generations.get(&client_id).copied() != Some(generation) {
            return false;
        }
        let guard = self.clients.pin();
        if guard.get(&client_id).is_some() {
            debug!(
                "Client ID collision detected for '{}', disconnecting old session",
                client_id
            );
        }
        guard.insert(client_id, sender);
        drop(guard);
        drop(generations);
        true
    }

    /// Whether `generation` is still the current owner generation for
    /// `client_id`. Generation 0 is never current.
    pub fn client_generation_is_current(&self, client_id: &str, generation: u64) -> bool {
        if generation == 0 {
            return false;
        }
        self.lock_generations().get(client_id).copied() == Some(generation)
    }

    pub fn add_subscription(&self, topic: Topic, client_id: ClientId) -> bool {
        // Hold the subscriptions write lock across the trie update and the
        // count update so the two cannot diverge under a concurrent
        // same-client-ID takeover interleaving.
        let mut subscriptions = rw_write(&self.subscriptions);
        let added = subscriptions.insert(&topic, &client_id);
        if added {
            let counts = self.subscription_counts.pin();
            let count = counts.get(&client_id).copied().unwrap_or(0) + 1;
            counts.insert(client_id, count);
        }
        drop(subscriptions);
        added
    }

    pub fn remove_subscription(&self, topic: &Topic, client_id: &ClientId) -> bool {
        let mut subscriptions = rw_write(&self.subscriptions);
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
    pub fn remove_client_subscriptions(&self, client_id: &ClientId) {
        // Check the count, remove trie entries and clear the count while
        // holding the write lock, so a concurrent add cannot slip in between
        // the trie clear and the count removal and be stranded in the trie.
        let mut subscriptions = rw_write(&self.subscriptions);
        if self.subscription_count(client_id) == 0 {
            return;
        }
        subscriptions.remove_all(client_id);
        self.subscription_counts.pin().remove(client_id);
        drop(subscriptions);
    }

    /// Like `add_subscription`, but only when `generation` is still the
    /// current owner of `client_id`. The ownership check and the trie/count
    /// update happen under the subscriptions write lock, which claims
    /// exclude themselves from via the read lock.
    pub fn add_subscription_if_current(
        &self,
        topic: Topic,
        client_id: ClientId,
        generation: u64,
    ) -> bool {
        let mut subscriptions = rw_write(&self.subscriptions);
        if !self.client_generation_is_current(&client_id, generation) {
            return false;
        }
        let added = subscriptions.insert(&topic, &client_id);
        if added {
            let counts = self.subscription_counts.pin();
            let count = counts.get(&client_id).copied().unwrap_or(0) + 1;
            counts.insert(client_id, count);
        }
        drop(subscriptions);
        added
    }

    /// Like `remove_subscription`, but only when `generation` is still the
    /// current owner of `client_id` (see `add_subscription_if_current`).
    pub fn remove_subscription_if_current(
        &self,
        topic: &Topic,
        client_id: &ClientId,
        generation: u64,
    ) -> bool {
        let mut subscriptions = rw_write(&self.subscriptions);
        if !self.client_generation_is_current(client_id, generation) {
            return false;
        }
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

    /// Remove every subscription for `client_id`, but only when
    /// `generation` is still the current owner. The ownership check and the
    /// removal are atomic with respect to claims (which hold the
    /// subscriptions read lock), so a cleanup that validated ownership
    /// before a takeover cannot delete the newer connection's
    /// subscriptions. Returns whether the removal was performed.
    pub fn remove_client_subscriptions_if_current(
        &self,
        client_id: &ClientId,
        generation: u64,
    ) -> bool {
        let mut subscriptions = rw_write(&self.subscriptions);
        if !self.client_generation_is_current(client_id, generation) {
            return false;
        }
        subscriptions.remove_all(client_id);
        self.subscription_counts.pin().remove(client_id);
        drop(subscriptions);
        true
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

    pub fn get_client_sender(&self, client_id: &str) -> Option<mpsc::Sender<Arc<Message>>> {
        let guard = self.clients.pin();
        guard.get(client_id).cloned()
    }

    /// Read guard over the subscription trie (used by tests).
    #[cfg(test)]
    pub(crate) fn subscriptions_read(&self) -> std::sync::RwLockReadGuard<'_, TopicTrie> {
        rw_read(&self.subscriptions)
    }

    /// Resolve every subscriber of `topic` to its message sender in one
    /// pass: a single subscription read lock and a single pin of the
    /// clients map for the whole fan-out, instead of an async lock
    /// acquisition and a map pin per subscriber per message. Subscribers
    /// with no live sender (parked/disconnected) are skipped.
    pub fn matching_senders(&self, topic: &str) -> Vec<(SubscriberId, mpsc::Sender<Arc<Message>>)> {
        let subscribers = {
            let subscriptions = rw_read(&self.subscriptions);
            subscriptions.find_matching(topic)
        };
        if subscribers.is_empty() {
            return Vec::new();
        }
        let clients = self.clients.pin();
        // Move (don't re-clone) each SubscriberId Arc into the result, and
        // reserve the exact capacity up front: this runs per publish, so
        // avoid both extra refcount atomics per subscriber and Vec growth
        // reallocations.
        let mut targets = Vec::with_capacity(subscribers.len());
        for client_id in subscribers {
            if let Some(sender) = clients.get(client_id.as_ref()) {
                targets.push((client_id, sender.clone()));
            }
        }
        targets
    }

    pub fn get_session_state(&self, client_id: &ClientId) -> Option<SessionState> {
        let sessions = rw_read(&self.sessions);
        sessions.get(client_id).cloned()
    }

    pub fn store_session_state(&self, client_id: ClientId, session_state: SessionState) {
        let mut sessions = rw_write(&self.sessions);
        if session_state.clean_session {
            sessions.remove(&client_id);
        } else {
            sessions.insert(client_id, session_state);
        }
    }

    /// Like `store_session_state`, but the generation check and the
    /// session-map replacement are atomic with respect to claims: the
    /// subscriptions write lock held across both excludes claims (read
    /// lock), so a newer connection cannot record in-flight state that
    /// this stale snapshot then overwrites. `None` generation means
    /// unconditional (legacy/manual sessions). Returns whether stored.
    pub fn store_session_state_if_current(
        &self,
        client_id: ClientId,
        generation: Option<u64>,
        session_state: SessionState,
    ) -> bool {
        let Some(generation) = generation else {
            self.store_session_state(client_id, session_state);
            return true;
        };
        let _subscriptions = rw_write(&self.subscriptions);
        let mut sessions = rw_write(&self.sessions);
        if !self.client_generation_is_current(&client_id, generation) {
            return false;
        }
        if session_state.clean_session {
            sessions.remove(&client_id);
        } else {
            sessions.insert(client_id, session_state);
        }
        true
    }

    pub fn add_in_flight_message(
        &self,
        client_id: &ClientId,
        packet_id: u16,
        message: Arc<Message>,
        qos: QoS,
    ) {
        let mut sessions = rw_write(&self.sessions);
        let session = sessions.entry(client_id.clone()).or_default();
        session
            .in_flight_messages
            .insert(packet_id, InFlightMessage { message, qos });
    }

    pub fn remove_in_flight_message(&self, client_id: &ClientId, packet_id: u16) {
        let mut sessions = rw_write(&self.sessions);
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
        state.register_client("test_client".to_string(), tx);
        let guard = state.clients.pin();
        assert!(guard.get(&"test_client".to_string()).is_some());
    }

    #[tokio::test]
    async fn test_register_client_replaces_old() {
        let state = BrokerState::new();
        let (tx1, _rx1) = mpsc::channel(10);
        let (tx2, _rx2) = mpsc::channel(10);
        state.register_client("test_client".to_string(), tx1);
        state.register_client("test_client".to_string(), tx2);
        let guard = state.clients.pin();
        assert!(guard.get(&"test_client".to_string()).is_some());
    }

    #[tokio::test]
    async fn test_unregister_client() {
        let state = BrokerState::new();
        let (tx, _rx) = mpsc::channel(10);
        state.register_client("test_client".to_string(), tx.clone());
        state.unregister_client(&"test_client".to_string(), &tx);
        let guard = state.clients.pin();
        assert!(guard.get(&"test_client".to_string()).is_none());
    }

    #[tokio::test]
    async fn test_add_subscription() {
        let state = BrokerState::new();
        state.add_subscription("test/topic".to_string(), "client1".to_string());
        state.add_subscription("test/+".to_string(), "client2".to_string());

        let subscriptions = state.subscriptions_read();
        let subscribers = subscriptions.find_matching("test/topic");
        assert_eq!(subscribers.len(), 2);
    }

    #[tokio::test]
    async fn test_remove_subscription() {
        let state = BrokerState::new();
        state.add_subscription("test/topic".to_string(), "client1".to_string());
        state.remove_subscription(&"test/topic".to_string(), &"client1".to_string());

        let subscriptions = state.subscriptions_read();
        let subscribers = subscriptions.find_matching("test/topic");
        assert_eq!(subscribers.len(), 0);
    }

    #[tokio::test]
    async fn test_get_client_sender() {
        let state = BrokerState::new();
        let (tx, _rx) = mpsc::channel(10);
        state.register_client("test_client".to_string(), tx);
        let sender = state.get_client_sender("test_client");
        assert!(sender.is_some());
    }

    #[tokio::test]
    async fn test_get_client_sender_not_found() {
        let state = BrokerState::new();
        let sender = state.get_client_sender("nonexistent");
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
        state.store_session_state("test_client".to_string(), session_state);

        let retrieved = state.get_session_state(&"test_client".to_string());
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
        state.store_session_state("test_client".to_string(), session_state);

        let retrieved = state.get_session_state(&"test_client".to_string());
        assert!(retrieved.is_some());
        assert_eq!(retrieved.unwrap().in_flight_messages.len(), 1);
    }

    #[tokio::test]
    async fn test_get_session_state_not_found() {
        let state = BrokerState::new();
        let retrieved = state.get_session_state(&"nonexistent".to_string());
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
        state.add_in_flight_message(&"test_client".to_string(), 1, message, QoS::AtLeastOnce);

        let session = state.get_session_state(&"test_client".to_string());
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
        state.add_in_flight_message(&"test_client".to_string(), 1, message, QoS::AtLeastOnce);
        state.remove_in_flight_message(&"test_client".to_string(), 1);

        let session = state.get_session_state(&"test_client".to_string());
        assert!(session.is_some());
        assert_eq!(session.unwrap().in_flight_messages.len(), 0);
    }

    #[tokio::test]
    async fn test_remove_in_flight_message_from_nonexistent_client() {
        let state = BrokerState::new();
        state.remove_in_flight_message(&"nonexistent".to_string(), 1);
    }
    #[tokio::test]
    async fn test_subscription_counts_and_remove_all() {
        let state = BrokerState::new();
        let client = "client1".to_string();
        assert!(state.add_subscription("a/b".to_string(), client.clone()));
        assert!(state.add_subscription("a/c".to_string(), client.clone()));
        assert!(!state.add_subscription("a/b".to_string(), client.clone()));
        assert_eq!(state.subscription_count("client1"), 2);

        assert!(state.remove_subscription(&"a/b".to_string(), &client));
        assert_eq!(state.subscription_count("client1"), 1);

        state.remove_client_subscriptions(&client);
        assert_eq!(state.subscription_count("client1"), 0);
        let subscriptions = state.subscriptions_read();
        assert!(subscriptions.find_matching("a/c").is_empty());
    }

    #[tokio::test]
    async fn test_unregister_client_reports_ownership() {
        let state = BrokerState::new();
        let client = "test_client".to_string();
        let (tx1, _rx1) = mpsc::channel(10);
        let (tx2, _rx2) = mpsc::channel(10);
        state.register_client(client.clone(), tx1.clone());
        // A newer connection replaces the sender: unregistering the old
        // sender must report `false` and leave the new registration intact.
        state.register_client(client.clone(), tx2.clone());
        assert!(!state.unregister_client(&client, &tx1));
        assert!(state.get_client_sender(&client).is_some());

        assert!(state.unregister_client(&client, &tx2));
        assert!(state.get_client_sender(&client).is_none());
    }

    #[tokio::test]
    async fn test_client_generation_claim_supersedes_previous() {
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

    #[tokio::test]
    async fn test_register_with_generation_rejects_stale() {
        let state = BrokerState::new();
        let client = "client1".to_string();
        let gen1 = state.claim_client_generation(&client);
        let (tx1, _rx1) = mpsc::channel(10);
        assert!(state.register_client_with_generation(client.clone(), tx1, gen1));

        // Newer connection claims the ID; registering with the stale
        // generation must fail and leave the newer registration untouched.
        let gen2 = state.claim_client_generation(&client);
        let (tx_stale, _rx_stale) = mpsc::channel(10);
        assert!(!state.register_client_with_generation(client.clone(), tx_stale, gen1));
        let (tx2, _rx2) = mpsc::channel(10);
        assert!(state.register_client_with_generation(client.clone(), tx2, gen2));
    }

    #[tokio::test]
    async fn test_conditional_mutations_reject_stale_generation() {
        let state = BrokerState::new();
        let client = "client1".to_string();
        let gen1 = state.claim_client_generation(&client);
        assert!(state.add_subscription("a/b".to_string(), client.clone()));
        // Subscription added through the conditional path under gen1.
        assert!(state.add_subscription_if_current("a/c".to_string(), client.clone(), gen1));
        assert_eq!(state.subscription_count(&client), 2);

        // Takeover: gen2 is current now.
        let gen2 = state.claim_client_generation(&client);
        assert!(!state.add_subscription_if_current("a/d".to_string(), client.clone(), gen1));
        assert!(!state.remove_client_subscriptions_if_current(&client, gen1));
        assert_eq!(state.subscription_count(&client), 2);
        assert!(state.remove_client_subscriptions_if_current(&client, gen2));
        assert_eq!(state.subscription_count(&client), 0);
    }

    #[tokio::test]
    async fn test_store_session_state_if_current_rejects_stale() {
        let state = BrokerState::new();
        let client = "client1".to_string();
        let gen1 = state.claim_client_generation(&client);
        let gen2 = state.claim_client_generation(&client);

        let stale = SessionState {
            clean_session: false,
            in_flight_messages: StdHashMap::new(),
        };
        assert!(!state.store_session_state_if_current(client.clone(), Some(gen1), stale));
        assert!(state.get_session_state(&client).is_none());

        let current = SessionState {
            clean_session: false,
            in_flight_messages: StdHashMap::new(),
        };
        assert!(state.store_session_state_if_current(client.clone(), Some(gen2), current));
        assert!(state.get_session_state(&client).is_some());
    }

    #[tokio::test]
    async fn test_release_client_generation_is_conditional() {
        let state = BrokerState::new();
        let client = "client1".to_string();
        let gen1 = state.claim_client_generation(&client);
        let gen2 = state.claim_client_generation(&client);

        // Releasing the stale generation must not reclaim the newer entry.
        state.release_client_generation(&client, gen1);
        assert!(state.client_generation_is_current(&client, gen2));

        state.release_client_generation(&client, gen2);
        assert!(!state.client_generation_is_current(&client, gen2));
    }
}
