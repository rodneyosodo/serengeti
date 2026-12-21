//! Message routing and per-subscription delivery adjustment.

use crate::broker::state::{BrokerState, DeliveryTarget};
use crate::broker::trie::SubscriberId;
use crate::protocol::types::{Message, now_ms};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc;
use tracing::{trace, warn};

/// Routes published messages to matching subscriptions with QoS adjustment,
/// retain-as-published handling and bounded concurrent slow-consumer waits.
pub struct Router {
    message_send_timeout: u64,
}

/// Outcome of one overlapped bounded wait for space in a full queue.
enum SendOutcome {
    Sent,
    Closed,
    TimedOut,
}

/// Build the per-subscriber copy of `message`: delivery QoS is the
/// lesser of published and granted QoS (3.8.3.1), the RETAIN flag
/// follows Retain As Published for live forwarding (3.3.1), the
/// matching Subscription Identifiers are attached, and the Message
/// Expiry Interval is rewritten to the remaining validity. Returns
/// `None` for an already-expired message.
fn adjusted_for(
    message: &Arc<Message>,
    target: &DeliveryTarget,
    now_ms: u64,
) -> Option<Arc<Message>> {
    if message.is_expired_at(now_ms) {
        return None;
    }
    // Fast path: when routing would not change any field (delivery
    // QoS not lowered, RETAIN flag unchanged, no property stripping
    // or subscription identifiers to apply, expiry rewrite a no-op),
    // share the original Arc instead of cloning the Message and
    // allocating a fresh one per subscriber. This is the common
    // QoS 0 fan-out shape.
    if (target.options.qos as u8) >= (message.qos as u8)
        && (target.options.retain_as_published || !message.retain)
        && target.subscription_identifiers.is_empty()
        && message.properties.topic_alias.is_none()
        && message.properties.subscription_identifiers.is_empty()
        && message.remaining_expiry_secs_at(now_ms) == message.properties.message_expiry_interval
    {
        return Some(Arc::clone(message));
    }
    let mut adjusted = (**message).clone();
    adjusted.qos = message.qos.min(target.options.qos);
    adjusted.retain = if target.options.retain_as_published {
        message.retain
    } else {
        false
    };
    adjusted.properties.strip_delivery_fields();
    adjusted
        .properties
        .subscription_identifiers
        .clone_from(&target.subscription_identifiers);
    adjusted.properties.message_expiry_interval = message.remaining_expiry_secs_at(now_ms);
    Some(Arc::new(adjusted))
}

impl Router {
    /// Create a router whose slow-subscriber waits are bounded by
    /// `message_send_timeout` seconds.
    pub fn new(message_send_timeout: u64) -> Self {
        Self {
            message_send_timeout,
        }
    }

    /// Deliver `message` to every subscriber of `topic`, applying
    /// each subscription's options (see `BrokerState::
    /// matching_delivery_targets`). Disconnected persistent-session
    /// subscribers instead get the message queued for redelivery
    /// after reconnect (QoS 1/2 only), honouring Session Expiry.
    ///
    /// Every live queue is tried non-blockingly first. Queues that
    /// are full are then waited on *concurrently* (one spawned task
    /// per full queue, all awaited before returning so
    /// per-subscriber ordering across publishes from this session
    /// is preserved): one publish incurs at most one
    /// `message_send_timeout` period in total, not one per slow
    /// subscriber, and a healthy subscriber later in the fan-out is
    /// never delayed behind earlier full queues.
    ///
    /// `own_sender` is the publishing session's own outbound sender,
    /// when known. A full own queue is never waited on: the session
    /// task itself is the only consumer that can free space, so
    /// waiting would stall until timeout. A self-delivery to an
    /// already-full queue is dropped (logged at trace level) rather
    /// than stalling the publisher and every later subscriber.
    pub async fn route_message(
        &self,
        state: &BrokerState,
        topic: &str,
        message: Arc<Message>,
        own_sender: Option<&mpsc::Sender<Arc<Message>>>,
        publisher_id: Option<&str>,
    ) {
        let targets = state.matching_delivery_targets(topic, publisher_id);

        trace!(
            "Routing message to topic '{}' - {} subscribers",
            topic,
            targets.len()
        );

        if targets.is_empty() {
            return;
        }

        let now = now_ms();
        let mut full: Vec<(SubscriberId, mpsc::Sender<Arc<Message>>, Arc<Message>)> = Vec::new();
        for target in targets {
            let Some(adjusted) = adjusted_for(&message, &target, now) else {
                trace!(
                    "Message for topic '{}' expired before delivery to '{}'",
                    topic, target.client_id
                );
                continue;
            };
            // Resolve the live sender, handling the reconnect race:
            // the target snapshot may show no sender while the client
            // reconnects (registering a live sender and draining the
            // offline queue) before we enqueue. A QoS 1/2 message for a
            // persistent session must reach either the offline queue
            // or the live sender — never silently dropped between them.
            let mut sender = target.sender;
            if sender.is_none() {
                let queued = adjusted.qos != crate::protocol::types::QoS::AtMostOnce
                    && state.enqueue_offline_message(&target.client_id, Arc::clone(&adjusted));
                if queued {
                    trace!("Queued message for offline client '{}'", target.client_id);
                    continue;
                }
                // Enqueue failed (session drained by a reconnect,
                // expired, or queue full): re-resolve the live sender
                // and fall through to live delivery when one exists.
                sender = state.get_client_sender(&target.client_id);
                if sender.is_none() {
                    // No live sender and nowhere to queue (expired
                    // session or full offline queue): drop.
                    continue;
                }
            }
            let sender = sender.expect("resolved above");
            match sender.try_send(Arc::clone(&adjusted)) {
                Ok(()) => {}
                Err(mpsc::error::TrySendError::Full(_)) => {
                    if own_sender.is_some_and(|own| own.same_channel(&sender)) {
                        trace!(
                            "Own subscriber queue full for client '{}'; \
                             dropping self-delivery instead of waiting on itself",
                            target.client_id
                        );
                    } else {
                        full.push((target.client_id, sender, adjusted));
                    }
                }
                Err(mpsc::error::TrySendError::Closed(_)) => {
                    // The captured sender may pre-date a takeover:
                    // retry once with the current live sender.
                    let retried = state
                        .get_client_sender(&target.client_id)
                        .filter(|retry| !retry.same_channel(&sender));
                    match retried {
                        Some(retry) => match retry.try_send(Arc::clone(&adjusted)) {
                            Ok(()) => {}
                            Err(mpsc::error::TrySendError::Full(_)) => {
                                if own_sender.is_some_and(|own| own.same_channel(&retry)) {
                                    trace!(
                                        "Own subscriber queue full for client '{}'; \
                                         dropping self-delivery instead of waiting on itself",
                                        target.client_id
                                    );
                                } else {
                                    full.push((target.client_id, retry, adjusted));
                                }
                            }
                            Err(mpsc::error::TrySendError::Closed(_)) => {
                                warn!(
                                    "Channel closed for client '{}', cannot send QoS {:?} message",
                                    target.client_id, adjusted.qos
                                );
                            }
                        },
                        None => {
                            warn!(
                                "Channel closed for client '{}', cannot send QoS {:?} message",
                                target.client_id, adjusted.qos
                            );
                        }
                    }
                }
            }
        }

        if full.is_empty() {
            return;
        }

        // Overlap the bounded waits: spawn one task per full queue
        // into a JoinSet and await them all, so total added latency
        // is one timeout period (or the slowest drain), not one per
        // slow subscriber. The JoinSet owns the sends: if this
        // routing future is dropped (caller cancelled), dropping
        // the set aborts the pending send tasks instead of
        // detaching them to deliver later into queues the caller no
        // longer watches.
        let timeout = Duration::from_secs(self.message_send_timeout);
        let mut pending = tokio::task::JoinSet::new();
        for (client_id, sender, adjusted) in full {
            pending.spawn(async move {
                let outcome = match tokio::time::timeout(timeout, sender.send(adjusted)).await {
                    Ok(Ok(())) => SendOutcome::Sent,
                    Ok(Err(_)) => SendOutcome::Closed,
                    Err(_) => SendOutcome::TimedOut,
                };
                (client_id, outcome)
            });
        }
        while let Some(joined) = pending.join_next().await {
            match joined {
                Ok((_, SendOutcome::Sent)) => {}
                Ok((client_id, SendOutcome::Closed)) => {
                    warn!(
                        "Failed to send QoS {:?} message to client '{}': channel closed",
                        message.qos, client_id
                    );
                }
                Ok((client_id, SendOutcome::TimedOut)) => {
                    warn!(
                        "Timeout sending QoS {:?} message to slow client '{}', dropping message",
                        message.qos, client_id
                    );
                }
                Err(error) => {
                    warn!(
                        "Routing task failed while awaiting subscriber space: {}",
                        error
                    );
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::types::QoS;

    #[tokio::test]
    async fn test_router_new() {
        let _router = Router::new(5);
    }

    #[tokio::test]
    async fn test_full_queues_do_not_delay_healthy_or_stack_timeouts() {
        // Two full queues: a healthy subscriber must still receive
        // promptly (everyone is try_sendn first), and routing must
        // finish after ONE timeout period total — a serial implementation
        // would take two periods (one per full queue) and fail below.
        let state = BrokerState::new();
        let router = Router::new(2);

        let filler = || {
            Arc::new(Message {
                topic: Arc::from("test/topic"),
                payload: bytes::Bytes::from("filler"),
                qos: QoS::AtMostOnce,
                retain: false,
                properties: Default::default(),
                published_at_ms: 0,
            })
        };
        let (slow1_tx, _slow1_rx) = mpsc::channel(1);
        slow1_tx.try_send(filler()).unwrap();
        let (slow2_tx, _slow2_rx) = mpsc::channel(1);
        slow2_tx.try_send(filler()).unwrap();
        let (healthy_tx, mut healthy_rx) = mpsc::channel(16);
        state.register_client("slow1".to_string(), slow1_tx);
        state.register_client("slow2".to_string(), slow2_tx);
        state.register_client("healthy".to_string(), healthy_tx);
        for client in ["slow1", "slow2", "healthy"] {
            state.add_subscription("test/topic".to_string(), client.to_string());
        }

        let message = Arc::new(Message {
            topic: Arc::from("test/topic"),
            payload: bytes::Bytes::from("test"),
            qos: QoS::AtMostOnce,
            retain: false,
            properties: Default::default(),
            published_at_ms: 0,
        });
        let began = std::time::Instant::now();
        let route = {
            let state = state.clone();
            let message = Arc::clone(&message);
            tokio::spawn(async move {
                router
                    .route_message(&state, "test/topic", message, None, None)
                    .await
            })
        };

        // Healthy subscriber receives while both full-queue waits are
        // still outstanding.
        let delivered =
            tokio::time::timeout(std::time::Duration::from_millis(500), healthy_rx.recv()).await;
        assert!(delivered.is_ok_and(|msg| msg.is_some()));
        assert!(
            !route.is_finished(),
            "routing should still be waiting on full queues"
        );

        route.await.unwrap();
        let elapsed = began.elapsed();
        assert!(
            elapsed < std::time::Duration::from_millis(3000),
            "routing took {elapsed:?}; serial waits would take >= 4s (2 queues x 2s timeout)"
        );
    }

    #[tokio::test]
    async fn test_cancelled_routing_aborts_pending_sends() {
        // Dropping the routing future must abort pending full-queue
        // sends (JoinSet ownership), not detach them to deliver later.
        let state = BrokerState::new();
        let router = Router::new(5);

        let (tx, mut rx) = mpsc::channel(1);
        tx.try_send(Arc::new(Message {
            topic: Arc::from("test/topic"),
            payload: bytes::Bytes::from("filler"),
            qos: QoS::AtMostOnce,
            retain: false,
            properties: Default::default(),
            published_at_ms: 0,
        }))
        .unwrap();
        state.register_client("slow".to_string(), tx);
        state.add_subscription("test/topic".to_string(), "slow".to_string());

        let message = Arc::new(Message {
            topic: Arc::from("test/topic"),
            payload: bytes::Bytes::from("test"),
            qos: QoS::AtMostOnce,
            retain: false,
            properties: Default::default(),
            published_at_ms: 0,
        });
        let route = {
            let state = state.clone();
            let message = Arc::clone(&message);
            tokio::spawn(async move {
                router
                    .route_message(&state, "test/topic", message, None, None)
                    .await
            })
        };
        // Let routing reach the pending-send wait, then cancel it.
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        route.abort();
        let _ = route.await;

        // Free space in the slow queue; the aborted send must not land.
        assert!(rx.recv().await.is_some());
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        assert!(
            matches!(rx.try_recv(), Err(mpsc::error::TryRecvError::Empty)),
            "cancelled routing still delivered its pending send"
        );
    }

    #[tokio::test]
    async fn test_own_full_queue_does_not_stall_routing() {
        // A self-subscribed publisher whose own queue is full must not
        // wait on space that only its own task can free.
        let state = BrokerState::new();
        let router = Router::new(5);

        let (tx, _rx) = mpsc::channel(1);
        tx.try_send(Arc::new(Message {
            topic: Arc::from("test/topic"),
            payload: bytes::Bytes::from("filler"),
            qos: QoS::AtMostOnce,
            retain: false,
            properties: Default::default(),
            published_at_ms: 0,
        }))
        .unwrap();
        state.register_client("self".to_string(), tx.clone());
        state.add_subscription("test/topic".to_string(), "self".to_string());

        let message = Arc::new(Message {
            topic: Arc::from("test/topic"),
            payload: bytes::Bytes::from("test"),
            qos: QoS::AtMostOnce,
            retain: false,
            properties: Default::default(),
            published_at_ms: 0,
        });
        let began = std::time::Instant::now();
        router
            .route_message(&state, "test/topic", message, Some(&tx), None)
            .await;
        assert!(
            began.elapsed() < std::time::Duration::from_millis(500),
            "routing to own full queue stalled for {:?}",
            began.elapsed()
        );
    }

    #[tokio::test]
    async fn test_offline_persistent_subscriber_queues_instead_of_dropping() {
        use crate::broker::state::SessionState;

        let state = BrokerState::new();
        let router = Router::new(5);
        state.add_subscription("test/topic".to_string(), "offline1".to_string());
        state.store_session_state(
            "offline1".to_string(),
            SessionState {
                clean_session: false,
                ..Default::default()
            },
        );
        let message = Arc::new(Message {
            topic: Arc::from("test/topic"),
            payload: bytes::Bytes::from("while-away"),
            qos: QoS::AtLeastOnce,
            retain: false,
            properties: Default::default(),
            published_at_ms: 0,
        });
        router
            .route_message(&state, "test/topic", message, None, Some("publisher"))
            .await;
        let stored = state
            .take_session_state(&"offline1".to_string())
            .expect("persistent session state present");
        assert_eq!(stored.queued_messages.len(), 1);
        assert_eq!(
            stored.queued_messages.front().unwrap().payload,
            bytes::Bytes::from("while-away")
        );
    }

    #[tokio::test]
    async fn test_router_message_qos0_no_subscribers() {
        let state = BrokerState::new();
        let router = Router::new(5);
        let message = Arc::new(Message {
            topic: Arc::from("test/topic"),
            payload: bytes::Bytes::from("test"),
            qos: QoS::AtMostOnce,
            retain: false,
            properties: Default::default(),
            published_at_ms: 0,
        });
        let topic = message.topic.clone();
        router
            .route_message(&state, &topic, message, None, None)
            .await;
    }

    #[tokio::test]
    async fn test_router_message_qos1_no_subscribers() {
        let state = BrokerState::new();
        let router = Router::new(5);
        let message = Arc::new(Message {
            topic: Arc::from("test/topic"),
            payload: bytes::Bytes::from("test"),
            qos: QoS::AtLeastOnce,
            retain: false,
            properties: Default::default(),
            published_at_ms: 0,
        });
        let topic = message.topic.clone();
        router
            .route_message(&state, &topic, message, None, None)
            .await;
    }

    #[tokio::test]
    async fn test_router_message_qos2_no_subscribers() {
        let state = BrokerState::new();
        let router = Router::new(5);
        let message = Arc::new(Message {
            topic: Arc::from("test/topic"),
            payload: bytes::Bytes::from("test"),
            qos: QoS::ExactlyOnce,
            retain: false,
            properties: Default::default(),
            published_at_ms: 0,
        });
        let topic = message.topic.clone();
        router
            .route_message(&state, &topic, message, None, None)
            .await;
    }
}
