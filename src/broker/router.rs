use crate::broker::state::BrokerState;
use crate::protocol::types::Message;
use std::sync::Arc;
use std::time::Duration;
use tracing::{trace, warn};

pub struct Router {
    message_send_timeout: u64,
}

impl Router {
    pub fn new(message_send_timeout: u64) -> Self {
        Self {
            message_send_timeout,
        }
    }

    pub async fn route_message(&self, state: &BrokerState, topic: &str, message: Arc<Message>) {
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

        for (client_id, sender) in targets {
            // Fast path: try_send first to avoid timeout overhead for fast
            // subscribers. On a full queue, wait (bounded) for space
            // instead of dropping — for every QoS level. Dropping QoS 0
            // messages the instant a burst fills the queue makes loss
            // depend on scheduler timing: a faster publisher path floods
            // the queue before the subscriber's task drains it, even when
            // the subscriber is keeping up over a slightly longer window.
            // Backpressure bounds memory by the queue capacity (the
            // publisher's session task waits, other clients are
            // unaffected), and the timeout still drops to a truly stuck
            // subscriber.
            match sender.try_send(Arc::clone(&message)) {
                Ok(()) => {}
                Err(tokio::sync::mpsc::error::TrySendError::Full(_)) => {
                    match Box::pin(tokio::time::timeout(
                        Duration::from_secs(self.message_send_timeout),
                        sender.send(Arc::clone(&message)),
                    ))
                    .await
                    {
                        Ok(Ok(())) => {}
                        Ok(Err(_)) => {
                            warn!(
                                "Failed to send QoS {:?} message to client '{}': channel closed",
                                message.qos, client_id
                            );
                        }
                        Err(_) => {
                            warn!(
                                "Timeout sending QoS {:?} message to slow client '{}', dropping message",
                                message.qos, client_id
                            );
                        }
                    }
                }
                Err(tokio::sync::mpsc::error::TrySendError::Closed(_)) => {
                    warn!(
                        "Channel closed for client '{}', cannot send QoS {:?} message",
                        client_id, message.qos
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
        router.route_message(&state, &topic, message).await;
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
        router.route_message(&state, &topic, message).await;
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
        router.route_message(&state, &topic, message).await;
    }
}
