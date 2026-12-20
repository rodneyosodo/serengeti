//! Shared broker state: subscriptions, client registry, retained messages,
//! session state, offline queues and shared-subscription routing.

use crate::broker::trie::{SubscriberId, TopicTrie};
use crate::protocol::types::{ClientId, Message, QoS, SubscriptionOptions, Topic, now_ms};
use crate::storage::RetainedStorage;
use papaya::HashMap;
use std::collections::HashMap as StdHashMap;
use std::collections::VecDeque;

/// Topic Alias Maximum advertised to MQTT 5.0 clients in CONNACK:
/// the broker accepts Topic Aliases 1..=16 on inbound PUBLISH.
pub const SERVER_TOPIC_ALIAS_MAXIMUM: u16 = 16;
/// Receive Maximum advertised to MQTT 5.0 clients in CONNACK.
pub const SERVER_RECEIVE_MAXIMUM: u16 = 1024;
/// Cap on messages queued for an offline persistent session.
pub const MAX_OFFLINE_QUEUED_MESSAGES: usize = 8192;

/// Split a shared-subscription filter `$share/<group>/<filter>`
/// (spec 4.8.2) into `(group, inner filter)`. Returns `None` for
/// ordinary filters and for malformed shared forms (empty group,
/// empty inner filter, wildcards in the group name); callers treat
/// a `$share/`-prefixed filter that returns `None` here as invalid.
pub fn split_shared_filter(filter: &str) -> Option<(String, String)> {
    let (group, inner) = split_shared_filter_ref(filter)?;
    Some((group.to_string(), inner.to_string()))
}

/// Zero-copy [`split_shared_filter`] for hot paths: borrows both
/// pieces out of the stored filter instead of allocating two Strings
/// per filter per publish.
fn split_shared_filter_ref(filter: &str) -> Option<(&str, &str)> {
    let rest = filter.strip_prefix("$share/")?;
    let (group, inner) = rest.split_once('/')?;
    if group.is_empty() || inner.is_empty() || group.contains('+') || group.contains('#') {
        return None;
    }
    Some((group, inner))
}

/// One resolved delivery recipient for a publish: the live sender if
/// the client is connected, plus the subscription options that
/// govern this delivery (adjusted QoS, retain handling, identifiers).
#[derive(Clone)]
/// One resolved delivery recipient for a publish: the live sender if
/// the client is connected, plus the subscription options that
/// govern this delivery (adjusted QoS, retain handling, identifiers).
pub struct DeliveryTarget {
    /// Subscriber client id.
    pub client_id: SubscriberId,
    /// Live outbound queue, or `None` for an offline persistent session.
    pub sender: Option<mpsc::Sender<Arc<Message>>>,
    /// Subscription options that affect delivery.
    pub options: SubscriptionOptions,
    /// Subscription identifiers attached to the delivered publish.
    pub subscription_identifiers: Vec<u32>,
    /// Shared subscription group name, if any.
    pub shared_group: Option<String>,
}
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
/// A QoS 1/2 message awaiting acknowledgement or redelivery.
pub struct InFlightMessage {
    /// The stored message.
    pub message: Arc<Message>,
    /// QoS under which it was sent.
    pub qos: QoS,
}

/// Persistent MQTT session state (subscriptions live separately in the trie).
#[derive(Clone)]
pub struct SessionState {
    /// Whether the session was created with Clean Session/Clean Start.
    pub clean_session: bool,
    /// Unacknowledged outbound QoS 1/2 messages by packet id.
    pub in_flight_messages: StdHashMap<u16, InFlightMessage>,
    /// QoS 1/2 messages published while a persistent session was
    /// offline, in publish order, delivered on reconnect.
    pub queued_messages: VecDeque<Arc<Message>>,
    /// Session-expiry deadline (unix ms); 0 = never expires
    /// (MQTT 3.1.1 persistent sessions and 5.0 expiry 0xFFFFFFFF).
    pub expires_at_ms: u64,
    /// Effective Session Expiry Interval the session was stored with.
    pub session_expiry_interval: u32,
}

impl Default for SessionState {
    fn default() -> Self {
        Self {
            clean_session: true,
            in_flight_messages: StdHashMap::new(),
            queued_messages: VecDeque::new(),
            expires_at_ms: 0,
            session_expiry_interval: 0,
        }
    }
}

impl SessionState {
    /// Whether the session expiry deadline has passed at `now_ms`.
    pub fn is_expired_at(&self, now_ms: u64) -> bool {
        self.expires_at_ms > 0 && now_ms >= self.expires_at_ms
    }
}

/// Thread-safe broker state shared by all sessions.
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
    // Bumped whenever an existing owner generation is replaced or
    // released, i.e. whenever some parked entry may have become stale.
    // The parking lot revalidates silent entries only after this moves.
    ownership_epoch: Arc<AtomicU64>,

    // Per-filter subscription options keyed by (client, raw filter);
    // raw filters keep their `$share/<group>/` prefix so overlapping
    // shared and non-shared subscriptions stay distinct. The trie
    // holds the de-shared inner filter for matching.
    // Indexed by client so publish routing only touches the
    // candidate client's own filters, never the whole map.
    subscription_options:
        Arc<RwLock<StdHashMap<ClientId, StdHashMap<String, SubscriptionOptions>>>>,

    // Round-robin counters per shared-subscription group name.
    shared_group_counters: Arc<Mutex<StdHashMap<String, u64>>>,

    // Monotonic connection sequence per client ID plus the
    // Clean Start flag of that latest connection. The delayed-will
    // logic uses this to tell whether the client reconnected (and
    // how) while a Will Delay Interval was running.
    client_connections: Arc<Mutex<StdHashMap<ClientId, (u64, bool)>>>,
    next_connection_sequence: Arc<AtomicU64>,
}

impl BrokerState {
    /// Create state with an in-memory retained-message store.
    pub fn new() -> Self {
        Self::with_storage(Arc::new(crate::storage::RetainedMemoryStorage::new()))
    }

    /// Create state using a custom retained-message storage backend.
    pub fn with_storage(storage: Arc<dyn RetainedStorage + Send + Sync>) -> Self {
        Self {
            subscriptions: Arc::new(RwLock::new(TopicTrie::new())),
            clients: Arc::new(HashMap::new()),
            retained_storage: storage,
            sessions: Arc::new(RwLock::new(StdHashMap::new())),
            subscription_counts: Arc::new(HashMap::new()),
            client_generations: Arc::new(Mutex::new(StdHashMap::new())),
            next_client_generation: Arc::new(AtomicU64::new(1)),
            ownership_epoch: Arc::new(AtomicU64::new(0)),
            subscription_options: Arc::new(RwLock::new(StdHashMap::new())),
            shared_group_counters: Arc::new(Mutex::new(StdHashMap::new())),
            client_connections: Arc::new(Mutex::new(StdHashMap::new())),
            next_connection_sequence: Arc::new(AtomicU64::new(1)),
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
        if generations.insert(client_id.clone(), generation).is_some() {
            self.ownership_epoch.fetch_add(1, Ordering::SeqCst);
        }
        generation
    }

    /// Counter that changes whenever an owner generation is superseded or
    /// released. A parked entry can only become stale after it moves.
    pub fn ownership_epoch(&self) -> u64 {
        self.ownership_epoch.load(Ordering::SeqCst)
    }

    /// Release the generation entry for `client_id`, but only if it still
    /// holds `generation`. Called on terminal paths (disconnect cleanup,
    /// parked expiry) so the map stays bounded by live client IDs, while a
    /// stale cleanup cannot reclaim a newer connection's entry.
    pub fn release_client_generation(&self, client_id: &ClientId, generation: u64) {
        let mut generations = self.lock_generations();
        if generations.get(client_id).copied() == Some(generation) {
            generations.remove(client_id);
            self.ownership_epoch.fetch_add(1, Ordering::SeqCst);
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

    /// Insert (or update) a subscription: trie entry for the inner
    /// filter plus the stored options under the raw filter. Assumes
    /// the subscriptions write lock is held. Returns `true` when the
    /// raw filter is new for this client.
    fn insert_subscription_locked(
        &self,
        subscriptions: &mut TopicTrie,
        raw_filter: &str,
        client_id: &ClientId,
        options: SubscriptionOptions,
    ) -> bool {
        let inner = split_shared_filter(raw_filter)
            .map(|(_, inner)| inner)
            .unwrap_or_else(|| raw_filter.to_string());
        subscriptions.insert(&inner, client_id);
        let mut stored = rw_write(&self.subscription_options);
        let per_client = stored.entry(client_id.clone()).or_default();
        let is_new = !per_client.contains_key(raw_filter);
        per_client.insert(raw_filter.to_string(), options);
        drop(stored);
        if is_new {
            let counts = self.subscription_counts.pin();
            let count = counts.get(client_id).copied().unwrap_or(0) + 1;
            counts.insert(client_id.clone(), count);
        }
        is_new
    }

    /// Remove one subscription's options/trie entry. Assumes the
    /// subscriptions write lock is held. Returns `true` if a stored
    /// subscription existed.
    fn remove_subscription_locked(
        &self,
        subscriptions: &mut TopicTrie,
        raw_filter: &str,
        client_id: &ClientId,
    ) -> bool {
        let inner = split_shared_filter(raw_filter)
            .map(|(_, inner)| inner)
            .unwrap_or_else(|| raw_filter.to_string());
        let removed_opt = {
            let mut stored = rw_write(&self.subscription_options);
            let removed = stored
                .get_mut(client_id)
                .is_some_and(|per_client| per_client.remove(raw_filter).is_some());
            if removed
                && stored
                    .get(client_id)
                    .is_some_and(|per_client| per_client.is_empty())
            {
                stored.remove(client_id);
            }
            removed
        };
        let removed_trie = subscriptions.remove(&inner, client_id);
        if !removed_opt && !removed_trie {
            return false;
        }
        // Another filter of this client may still cover the same
        // inner topic (overlapping shared groups): keep the trie
        // entry alive for it.
        if removed_trie {
            let still_covered = {
                let stored = rw_read(&self.subscription_options);
                stored.get(client_id).is_some_and(|per_client| {
                    per_client.keys().any(|f| {
                        split_shared_filter(f)
                            .map(|(_, i)| i)
                            .unwrap_or_else(|| f.clone())
                            == inner
                    })
                })
            };
            if still_covered {
                subscriptions.insert(&inner, client_id);
            }
        }
        if removed_opt {
            let counts = self.subscription_counts.pin();
            let count = counts.get(client_id).copied().unwrap_or(0);
            if count <= 1 {
                counts.remove(client_id);
            } else {
                counts.insert(client_id.clone(), count - 1);
            }
        }
        removed_opt || removed_trie
    }

    fn clear_subscription_options_for(&self, client_id: &ClientId) {
        let mut stored = rw_write(&self.subscription_options);
        stored.remove(client_id);
    }

    pub fn add_subscription(&self, topic: Topic, client_id: ClientId) -> bool {
        // Hold the subscriptions write lock across the trie update and the
        // count update so the two cannot diverge under a concurrent
        // same-client-ID takeover interleaving.
        let mut subscriptions = rw_write(&self.subscriptions);
        let added = self.insert_subscription_locked(
            &mut subscriptions,
            &topic,
            &client_id,
            SubscriptionOptions::default(),
        );
        drop(subscriptions);
        added
    }

    /// Like `add_subscription`, with explicit MQTT 5.0 subscription
    /// options (QoS, No Local, Retain As Published, Retain Handling,
    /// Subscription Identifier) stored for delivery-time decisions.
    pub fn add_subscription_with_options(
        &self,
        topic: Topic,
        client_id: ClientId,
        options: SubscriptionOptions,
    ) -> bool {
        let mut subscriptions = rw_write(&self.subscriptions);
        let added =
            self.insert_subscription_locked(&mut subscriptions, &topic, &client_id, options);
        drop(subscriptions);
        added
    }

    pub fn remove_subscription(&self, topic: &Topic, client_id: &ClientId) -> bool {
        let mut subscriptions = rw_write(&self.subscriptions);
        let removed = self.remove_subscription_locked(&mut subscriptions, topic, client_id);
        drop(subscriptions);
        removed
    }

    /// Snapshot of one client's stored subscriptions as
    /// `(raw filter, options)` pairs.
    pub fn client_subscriptions(&self, client_id: &str) -> Vec<(String, SubscriptionOptions)> {
        let stored = rw_read(&self.subscription_options);
        stored
            .get(client_id)
            .map(|per_client| {
                per_client
                    .iter()
                    .map(|(f, o)| (f.clone(), *o))
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default()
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
            self.clear_subscription_options_for(client_id);
            return;
        }
        subscriptions.remove_all(client_id);
        self.subscription_counts.pin().remove(client_id);
        self.clear_subscription_options_for(client_id);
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
        let added = self.insert_subscription_locked(
            &mut subscriptions,
            &topic,
            &client_id,
            SubscriptionOptions::default(),
        );
        drop(subscriptions);
        added
    }

    /// Like `add_subscription_if_current`, with explicit options.
    pub fn add_subscription_with_options_if_current(
        &self,
        topic: Topic,
        client_id: ClientId,
        options: SubscriptionOptions,
        generation: u64,
    ) -> bool {
        let mut subscriptions = rw_write(&self.subscriptions);
        if !self.client_generation_is_current(&client_id, generation) {
            return false;
        }
        let added =
            self.insert_subscription_locked(&mut subscriptions, &topic, &client_id, options);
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
        let removed = self.remove_subscription_locked(&mut subscriptions, topic, client_id);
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
        self.clear_subscription_options_for(client_id);
        drop(subscriptions);
        true
    }

    pub async fn store_retained(&self, topic: Arc<str>, message: Arc<Message>) {
        // Retained copies never carry delivery-scoped properties.
        let message = if message.properties.topic_alias.is_some()
            || !message.properties.subscription_identifiers.is_empty()
        {
            let mut stripped = (*message).clone();
            stripped.properties.strip_delivery_fields();
            Arc::new(stripped)
        } else {
            message
        };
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

    /// Resolve delivery targets for one publish (spec 3.8.4 / 4.8):
    /// overlapping non-shared subscriptions collapse to one copy at
    /// the highest granted QoS among eligible filters (No Local
    /// filters of the publisher itself are ineligible), carrying all
    /// matching Subscription Identifiers. Shared subscriptions are
    /// selected independently per distinct (ShareName, filter) pair
    /// — each delivers to exactly one member (round-robin) — and a
    /// client's ordinary subscription never suppresses its shared
    /// memberships. The `$`
    /// wildcard rule (4.7.2) is applied on the stored filters, so a
    /// trie hit from a wildcard-first filter never delivers `$...`
    /// topics. Clients with no live sender are returned with
    /// `sender: None` for offline queueing decisions by the caller.
    #[allow(clippy::type_complexity)] // (group, inner) -> per-client match entries
    pub fn matching_delivery_targets(
        &self,
        topic: &str,
        publisher_id: Option<&str>,
    ) -> Vec<DeliveryTarget> {
        let candidate_ids = {
            let subscriptions = rw_read(&self.subscriptions);
            subscriptions.find_matching(topic)
        };
        if candidate_ids.is_empty() {
            return Vec::new();
        }

        // Snapshot this publish's matching filters per candidate.
        let stored = rw_read(&self.subscription_options);
        let clients = self.clients.pin();

        // Usually one target per candidate: size once instead of growing
        // (3 reallocations per publish at 10 subscribers).
        let mut targets: Vec<DeliveryTarget> = Vec::with_capacity(candidate_ids.len());
        // Keyed by (ShareName, inner filter): distinct shared
        // subscriptions that happen to share a group name still
        // select (and deliver) independently (4.8.2).
        let mut shared_groups: StdHashMap<(String, String), Vec<DeliveryTarget>> =
            StdHashMap::new();

        // `find_matching` already returns each client once. Candidate
        // order does not matter: each non-shared target is delivered
        // independently, and shared-group members are sorted by client
        // ID below before the round-robin pick.
        for client_id in candidate_ids {
            let per_client = stored.get(client_id.as_ref());
            let is_self = publisher_id == Some(client_id.as_ref());

            // Legacy fallback: a trie entry with no stored options
            // (direct trie manipulation) behaves as a default sub.
            if per_client.is_none_or(|m| m.is_empty()) {
                targets.push(DeliveryTarget {
                    client_id: Arc::clone(&client_id),
                    sender: clients.get(client_id.as_ref()).cloned(),
                    options: SubscriptionOptions::default(),
                    subscription_identifiers: Vec::new(),
                    shared_group: None,
                });
                continue;
            }
            let per_client = per_client.expect("checked non-empty above");

            // Accumulate this client's delivery decisions on borrowed
            // filters — no per-filter String clones and no intermediate
            // match Vecs (this runs per candidate per publish).
            // `best` ties take the later filter in sorted-filter order,
            // matching the previous max_by_key behaviour.
            let mut any_match = false;
            let mut best_nonshared: Option<SubscriptionOptions> = None;
            let mut nonshared_ids: Vec<u32> = Vec::new();
            // Per-client shared buckets: (group, inner, best, ids),
            // indexed by a borrowed-key map so a client with thousands
            // of distinct shared groups aggregates in O(1) per filter
            // instead of an O(n) bucket scan per filter (O(n²) total
            // under the subscription_options read lock).
            let mut shared_buckets: Vec<(&str, &str, SubscriptionOptions, Vec<u32>)> = Vec::new();
            let mut shared_index: StdHashMap<(&str, &str), usize> = StdHashMap::new();
            let mut sender_cache: Option<Option<mpsc::Sender<Arc<Message>>>> = None;

            {
                #[allow(clippy::too_many_arguments)]
                fn consider<'a>(
                    raw: &'a str,
                    opts: &SubscriptionOptions,
                    topic: &str,
                    is_self: bool,
                    any_match: &mut bool,
                    best_nonshared: &mut Option<SubscriptionOptions>,
                    nonshared_ids: &mut Vec<u32>,
                    shared_buckets: &mut Vec<(&'a str, &'a str, SubscriptionOptions, Vec<u32>)>,
                    shared_index: &mut StdHashMap<(&'a str, &'a str), usize>,
                ) {
                    let (group, inner) = match split_shared_filter_ref(raw) {
                        Some((g, inner)) => (Some(g), inner),
                        None => (None, raw),
                    };
                    if !crate::utils::topic_matches(topic, inner) {
                        return;
                    }
                    *any_match = true;
                    match group {
                        None => {
                            if opts.no_local && is_self {
                                return;
                            }
                            if best_nonshared.is_none_or(|b| (opts.qos as u8) >= (b.qos as u8)) {
                                *best_nonshared = Some(*opts);
                            }
                            if let Some(id) = opts.subscription_identifier {
                                nonshared_ids.push(id);
                            }
                        }
                        Some(group) => {
                            if let Some(&idx) = shared_index.get(&(group, inner)) {
                                let bucket = &mut shared_buckets[idx];
                                if (opts.qos as u8) >= (bucket.2.qos as u8) {
                                    bucket.2 = *opts;
                                }
                                if let Some(id) = opts.subscription_identifier {
                                    bucket.3.push(id);
                                }
                            } else {
                                let mut ids = Vec::new();
                                if let Some(id) = opts.subscription_identifier {
                                    ids.push(id);
                                }
                                shared_index.insert((group, inner), shared_buckets.len());
                                shared_buckets.push((group, inner, *opts, ids));
                            }
                        }
                    }
                }

                if per_client.len() == 1 {
                    // Fast path: one filter (the overwhelmingly common
                    // case) needs no sorted Vec at all.
                    let (raw, opts) = per_client.iter().next().expect("len checked");
                    consider(
                        raw,
                        opts,
                        topic,
                        is_self,
                        &mut any_match,
                        &mut best_nonshared,
                        &mut nonshared_ids,
                        &mut shared_buckets,
                        &mut shared_index,
                    );
                } else {
                    let mut sorted_filters: Vec<(&String, &SubscriptionOptions)> =
                        per_client.iter().collect();
                    sorted_filters.sort_by(|a, b| a.0.cmp(b.0));
                    for (raw, opts) in sorted_filters {
                        consider(
                            raw,
                            opts,
                            topic,
                            is_self,
                            &mut any_match,
                            &mut best_nonshared,
                            &mut nonshared_ids,
                            &mut shared_buckets,
                            &mut shared_index,
                        );
                    }
                }
            }

            if !any_match {
                continue;
            }
            if let Some(best) = best_nonshared {
                nonshared_ids.sort_unstable();
                nonshared_ids.dedup();
                let sender =
                    sender_cache.get_or_insert_with(|| clients.get(client_id.as_ref()).cloned());
                targets.push(DeliveryTarget {
                    client_id: Arc::clone(&client_id),
                    sender: sender.clone(),
                    options: best,
                    subscription_identifiers: nonshared_ids,
                    shared_group: None,
                });
            }

            // Shared memberships are independent of the ordinary
            // subscription above: group by (ShareName, inner filter).
            // Buckets were accumulated borrowed above; the owned key
            // Strings are allocated only now, only for shared subs.
            for (group, inner, best, mut ids) in shared_buckets {
                ids.sort_unstable();
                ids.dedup();
                let sender =
                    sender_cache.get_or_insert_with(|| clients.get(client_id.as_ref()).cloned());
                shared_groups
                    .entry((group.to_string(), inner.to_string()))
                    .or_default()
                    .push(DeliveryTarget {
                        client_id: Arc::clone(&client_id),
                        sender: sender.clone(),
                        options: best,
                        subscription_identifiers: ids,
                        shared_group: None,
                    });
            }
        }
        drop(stored);
        drop(clients);

        // One member per distinct shared subscription, round-robin
        // across publishes.
        let mut group_keys: Vec<(String, String)> = shared_groups.keys().cloned().collect();
        group_keys.sort_unstable();
        for (group, inner) in group_keys {
            let counter_key = format!("{group}\u{0}{inner}");
            let mut members = shared_groups
                .remove(&(group.clone(), inner))
                .unwrap_or_default();
            members.sort_by(|a, b| a.client_id.cmp(&b.client_id));
            if members.is_empty() {
                continue;
            }
            let counter = {
                let mut counters = match self.shared_group_counters.lock() {
                    Ok(g) => g,
                    Err(poisoned) => poisoned.into_inner(),
                };
                let entry = counters.entry(counter_key).or_insert(0);
                let value = *entry;
                *entry = entry.wrapping_add(1);
                value
            };
            let mut chosen = members[(counter as usize) % members.len()].clone();
            chosen.shared_group = Some(group);
            targets.push(chosen);
        }

        targets
    }

    /// Note a new network connection for `client_id`. Returns the
    /// connection sequence number; `connection_clean_start_since`
    /// compares later sequences against it.
    pub fn note_new_connection(&self, client_id: &ClientId, clean_start: bool) -> u64 {
        let sequence = self.next_connection_sequence.fetch_add(1, Ordering::SeqCst);
        let mut connections = match self.client_connections.lock() {
            Ok(g) => g,
            Err(poisoned) => poisoned.into_inner(),
        };
        connections.insert(client_id.clone(), (sequence, clean_start));
        sequence
    }

    /// If a connection newer than `sequence` has been noted for this
    /// client, returns that connection's Clean Start flag.
    pub fn connection_clean_start_since(&self, client_id: &str, sequence: u64) -> Option<bool> {
        let connections = self
            .client_connections
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        let (latest_seq, clean_start) = connections.get(client_id)?;
        (*latest_seq > sequence).then_some(*clean_start)
    }

    /// Queue a message for a disconnected persistent session.
    /// Returns false when there is no live (unexpired) session to
    /// queue into or the queue is at its cap.
    pub fn enqueue_offline_message(&self, client_id: &str, message: Arc<Message>) -> bool {
        if self.prune_expired_session(client_id) {
            return false;
        }
        let mut sessions = rw_write(&self.sessions);
        let Some(session) = sessions.get_mut(client_id) else {
            return false;
        };
        if session.queued_messages.len() >= MAX_OFFLINE_QUEUED_MESSAGES {
            return false;
        }
        session.queued_messages.push_back(message);
        true
    }

    /// Remove a session (and its subscriptions) if its Session
    /// Expiry deadline has passed. Returns whether it pruned.
    pub fn prune_expired_session(&self, client_id: &str) -> bool {
        let expired = {
            let sessions = rw_read(&self.sessions);
            sessions
                .get(client_id)
                .is_some_and(|s| s.is_expired_at(now_ms()))
        };
        if !expired {
            return false;
        }
        self.remove_client_subscriptions(&client_id.to_string());
        let mut sessions = rw_write(&self.sessions);
        sessions.remove(client_id).is_some()
    }

    /// Prune every expired session; returns how many were removed.
    pub fn prune_expired_sessions(&self) -> usize {
        let ids: Vec<ClientId> = {
            let sessions = rw_read(&self.sessions);
            sessions.keys().cloned().collect()
        };
        ids.iter()
            .filter(|id| self.prune_expired_session(id))
            .count()
    }

    /// Remove and return a stored session state (consumed on
    /// reconnect so it can be rebuilt by the new connection).
    pub fn take_session_state(&self, client_id: &ClientId) -> Option<SessionState> {
        let mut sessions = rw_write(&self.sessions);
        sessions.remove(client_id)
    }

    pub fn remove_session_state(&self, client_id: &ClientId) {
        let mut sessions = rw_write(&self.sessions);
        sessions.remove(client_id);
    }

    /// Remove a stored session state only while `generation` still
    /// owns `client_id` (atomically, under the subscriptions write
    /// lock that generation claims exclude themselves from via the
    /// read lock). A stale cleanup must not delete its successor's
    /// in-flight state. `None` generation means unconditional
    /// (legacy/manual sessions). Returns whether removal was allowed.
    pub fn remove_session_state_if_current(
        &self,
        client_id: &ClientId,
        generation: Option<u64>,
    ) -> bool {
        let Some(generation) = generation else {
            self.remove_session_state(client_id);
            return true;
        };
        let _subscriptions = rw_write(&self.subscriptions);
        if !self.client_generation_is_current(client_id, generation) {
            return false;
        }
        let mut sessions = rw_write(&self.sessions);
        sessions.remove(client_id);
        true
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
            properties: Default::default(),
            published_at_ms: 0,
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
            queued_messages: Default::default(),
            expires_at_ms: 0,
            session_expiry_interval: 0,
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
            properties: Default::default(),
            published_at_ms: 0,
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
            queued_messages: Default::default(),
            expires_at_ms: 0,
            session_expiry_interval: 0,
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
            properties: Default::default(),
            published_at_ms: 0,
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
            properties: Default::default(),
            published_at_ms: 0,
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
            queued_messages: Default::default(),
            expires_at_ms: 0,
            session_expiry_interval: 0,
        };
        assert!(!state.store_session_state_if_current(client.clone(), Some(gen1), stale));
        assert!(state.get_session_state(&client).is_none());

        let current = SessionState {
            clean_session: false,
            in_flight_messages: StdHashMap::new(),
            queued_messages: Default::default(),
            expires_at_ms: 0,
            session_expiry_interval: 0,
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
