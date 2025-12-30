use crate::broker::state::BrokerState;
use crate::protocol::types::{Message, Topic};
use std::sync::Arc;
use std::time::Duration;
use tracing::{trace, warn};

pub struct Router {
    state: BrokerState,
    message_send_timeout: u64,
}

impl Router {
    pub fn new(state: BrokerState, message_send_timeout: u64) -> Self {
        Self {
            state,
            message_send_timeout,
        }
    }

    pub async fn route_message(&self, topic: &Topic, message: Arc<Message>) {
        let subscriptions = self.state.subscriptions.read().await;
        let subscribers: Vec<_> = subscriptions.find_matching(topic).into_iter().collect();
        drop(subscriptions);

        trace!(
            "Routing message to topic '{}' - {} subscribers",
            topic,
            subscribers.len()
        );
        for client_id in subscribers {
            if let Some(sender) = self.state.get_client_sender(&client_id).await {
                match message.qos {
                    crate::protocol::types::QoS::AtMostOnce => {
                        if sender.try_send(Arc::clone(&message)).is_err() {
                            trace!(
                                "Channel full for client '{}', QoS 0 message dropped",
                                client_id
                            );
                        }
                    }
                    _ => {
                        match tokio::time::timeout(
                            Duration::from_secs(self.message_send_timeout),
                            sender.send(Arc::clone(&message)),
                        )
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
        let state = BrokerState::new();
        let _router = Router::new(state, 5);
    }

    #[tokio::test]
    async fn test_router_message_qos0_no_subscribers() {
        let state = BrokerState::new();
        let router = Router::new(state, 5);
        let message = Arc::new(Message {
            topic: "test/topic".to_string(),
            payload: bytes::Bytes::from("test"),
            qos: QoS::AtMostOnce,
            retain: false,
        });
        let topic = message.topic.clone();
        router.route_message(&topic, message).await;
    }

    #[tokio::test]
    async fn test_router_message_qos1_no_subscribers() {
        let state = BrokerState::new();
        let router = Router::new(state, 5);
        let message = Arc::new(Message {
            topic: "test/topic".to_string(),
            payload: bytes::Bytes::from("test"),
            qos: QoS::AtLeastOnce,
            retain: false,
        });
        let topic = message.topic.clone();
        router.route_message(&topic, message).await;
    }

    #[tokio::test]
    async fn test_router_message_qos2_no_subscribers() {
        let state = BrokerState::new();
        let router = Router::new(state, 5);
        let message = Arc::new(Message {
            topic: "test/topic".to_string(),
            payload: bytes::Bytes::from("test"),
            qos: QoS::ExactlyOnce,
            retain: false,
        });
        let topic = message.topic.clone();
        router.route_message(&topic, message).await;
    }
}
