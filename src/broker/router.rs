use crate::broker::state::BrokerState;
use crate::broker::trie::SubscriberId;
use crate::protocol::types::Message;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc;
use tracing::{trace, warn};

pub struct Router {
    message_send_timeout: u64,
}

/// Outcome of one overlapped bounded wait for space in a full queue.
enum SendOutcome {
    Sent,
    Closed,
    TimedOut,
}

impl Router {
    pub fn new(message_send_timeout: u64) -> Self {
        Self {
            message_send_timeout,
        }
    }

    /// Deliver `message` to every subscriber of `topic`.
    ///
    /// Every queue is tried non-blockingly first. Queues that are full
    /// are then waited on *concurrently* (one spawned task per full
    /// queue, all awaited before returning so per-subscriber ordering
    /// across publishes from this session is preserved): one publish
    /// incurs at most one `message_send_timeout` period in total, not
    /// one per slow subscriber, and a healthy subscriber later in the
    /// fan-out is never delayed behind earlier full queues.
    ///
    /// `own_sender` is the publishing session's own outbound sender,
    /// when known. A full own queue is never waited on: the session
    /// task itself is the only consumer that can free space, so waiting
    /// would stall until timeout. The session loop services its
    /// outbound queue between buffered packets, which normally keeps
    /// space available; a self-delivery to an already-full queue is
    /// dropped (logged at trace level) rather than stalling the
    /// publisher and every later subscriber.
    pub async fn route_message(
        &self,
        state: &BrokerState,
        topic: &str,
        message: Arc<Message>,
        own_sender: Option<&mpsc::Sender<Arc<Message>>>,
    ) {
        // One lock acquisition, one clients-map pin and one trie walk for
        // the whole fan-out (see `BrokerState::matching_senders`).
        let targets = state.matching_senders(topic);

        trace!(
            "Routing message to topic '{}' - {} subscribers",
            topic,
            targets.len()
        );

        if targets.is_empty() {
            return;
        }

        // Fast path for everyone: try_send first. On a full queue, wait
        // (bounded) for space instead of dropping — for every QoS level.
        // Dropping QoS 0 the instant a burst fills the queue makes loss
        // depend on scheduler timing: a faster publisher path floods the
        // queue before the subscriber's task drains it, even when the
        // subscriber is keeping up over a slightly longer window.
        // Backpressure bounds memory by the queue capacity (the
        // publisher's session task waits, other clients are unaffected),
        // and the timeout still drops to a truly stuck subscriber.
        let mut full: Vec<(SubscriberId, mpsc::Sender<Arc<Message>>)> = Vec::new();
        for (client_id, sender) in targets {
            match sender.try_send(Arc::clone(&message)) {
                Ok(()) => {}
                Err(mpsc::error::TrySendError::Full(_)) => {
                    if own_sender.is_some_and(|own| own.same_channel(&sender)) {
                        trace!(
                            "Own subscriber queue full for client '{}'; \
                             dropping self-delivery instead of waiting on itself",
                            client_id
                        );
                    } else {
                        full.push((client_id, sender));
                    }
                }
                Err(mpsc::error::TrySendError::Closed(_)) => {
                    warn!(
                        "Channel closed for client '{}', cannot send QoS {:?} message",
                        client_id, message.qos
                    );
                }
            }
        }

        if full.is_empty() {
            return;
        }

        // Overlap the bounded waits: spawn one task per full queue into
        // a JoinSet and await them all, so total added latency is one
        // timeout period (or the slowest drain), not one per slow
        // subscriber. The JoinSet owns the sends: if this routing
        // future is dropped (caller cancelled), dropping the set aborts
        // the pending send tasks instead of detaching them to deliver
        // later into queues the caller no longer watches.
        let timeout = Duration::from_secs(self.message_send_timeout);
        let mut pending = tokio::task::JoinSet::new();
        for (client_id, sender) in full {
            let message = Arc::clone(&message);
            pending.spawn(async move {
                let outcome = match tokio::time::timeout(timeout, sender.send(message)).await {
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
        });
        let began = std::time::Instant::now();
        let route = {
            let state = state.clone();
            let message = Arc::clone(&message);
            tokio::spawn(async move {
                router
                    .route_message(&state, "test/topic", message, None)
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
        }))
        .unwrap();
        state.register_client("slow".to_string(), tx);
        state.add_subscription("test/topic".to_string(), "slow".to_string());

        let message = Arc::new(Message {
            topic: Arc::from("test/topic"),
            payload: bytes::Bytes::from("test"),
            qos: QoS::AtMostOnce,
            retain: false,
        });
        let route = {
            let state = state.clone();
            let message = Arc::clone(&message);
            tokio::spawn(async move {
                router
                    .route_message(&state, "test/topic", message, None)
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
        }))
        .unwrap();
        state.register_client("self".to_string(), tx.clone());
        state.add_subscription("test/topic".to_string(), "self".to_string());

        let message = Arc::new(Message {
            topic: Arc::from("test/topic"),
            payload: bytes::Bytes::from("test"),
            qos: QoS::AtMostOnce,
            retain: false,
        });
        let began = std::time::Instant::now();
        router
            .route_message(&state, "test/topic", message, Some(&tx))
            .await;
        assert!(
            began.elapsed() < std::time::Duration::from_millis(500),
            "routing to own full queue stalled for {:?}",
            began.elapsed()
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
        });
        let topic = message.topic.clone();
        router.route_message(&state, &topic, message, None).await;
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
        });
        let topic = message.topic.clone();
        router.route_message(&state, &topic, message, None).await;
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
        });
        let topic = message.topic.clone();
        router.route_message(&state, &topic, message, None).await;
    }
}
