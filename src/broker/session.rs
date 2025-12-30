use crate::auth::AuthManager;
use crate::broker::router::Router;
use crate::broker::state::{BrokerState, SessionState};
use crate::error::MqttError;
use crate::protocol::packet::{
    validate_client_id, validate_topic_filter, validate_topic_name, Packet,
};
use crate::protocol::types::{ClientId, Message, QoS};
use bytes::{BufMut, BytesMut};
use std::collections::HashSet;
use std::sync::Arc;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, trace, warn};
use uuid::Uuid;

pub struct Session {
    client_id: Option<ClientId>,
    state: BrokerState,
    router: Router,
    stream: TcpStream,
    read_buf: BytesMut,
    write_buf: BytesMut,
    message_rx: Option<mpsc::Receiver<Arc<Message>>>,
    next_packet_id: u16,
    in_flight_packet_ids: HashSet<u16>,
    qos2_messages: std::collections::HashMap<u16, Arc<Message>>,
    pending_acks: std::collections::HashMap<u16, (QoS, Arc<Message>)>,
    clean_session: bool,
    keep_alive: u16,
    last_activity: tokio::time::Instant,
    keepalive_deadline: Option<tokio::time::Instant>,
    incomplete_packet_attempts: usize,
    will_message: Option<WillInfo>,
    auth_manager: AuthManager,
    username: Option<String>,
    shutdown_token: CancellationToken,
    buffer_size: usize,
    max_read_buffer_size: usize,
    max_retained_buffer_size: usize,
    max_packet_errors: usize,
}

struct WillInfo {
    topic: String,
    message: bytes::Bytes,
    qos: QoS,
    retain: bool,
}

impl Session {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        stream: TcpStream,
        state: BrokerState,
        buffer_size: usize,
        max_read_buffer_size: usize,
        max_retained_buffer_size: usize,
        max_packet_errors: usize,
        message_send_timeout: usize,
        auth_manager: AuthManager,
        shutdown_token: CancellationToken,
    ) -> Self {
        let router = Router::new(state.clone(), message_send_timeout as u64);
        Self {
            client_id: None,
            state,
            router,
            stream,
            read_buf: BytesMut::with_capacity(buffer_size),
            write_buf: BytesMut::with_capacity(buffer_size),
            message_rx: None,
            next_packet_id: 1,
            in_flight_packet_ids: HashSet::new(),
            qos2_messages: std::collections::HashMap::new(),
            pending_acks: std::collections::HashMap::new(),
            clean_session: true,
            keep_alive: 0,
            last_activity: tokio::time::Instant::now(),
            keepalive_deadline: None,
            incomplete_packet_attempts: 0,
            will_message: None,
            auth_manager,
            username: None,
            shutdown_token,
            buffer_size,
            max_read_buffer_size,
            max_retained_buffer_size,
            max_packet_errors,
        }
    }

    pub async fn run(mut self) -> Result<(), MqttError> {
        let mut message_rx = None;
        let shutdown_token = self.shutdown_token.clone();

        loop {
            if self.message_rx.is_some() && message_rx.is_none() {
                message_rx = self.message_rx.take();
            }

            let keepalive_deadline = self.keepalive_deadline;

            tokio::select! {
                result = self.read_packet() => {
                    match result {
                        Ok(Some(packet)) => {
                            self.last_activity = tokio::time::Instant::now();
                            self.update_keepalive_deadline();
                            if let Err(e) = self.handle_packet(packet).await {
                                error!("Error handling packet: {}", e);
                                break;
                            }
                        }
                        Ok(None) => {
                            debug!("Client disconnected");
                            break;
                        }
                        Err(e) => {
                            error!("Error reading packet: {}", e);
                            break;
                        }
                    }
                }
                Some(msg) = async {
                    match &mut message_rx {
                        Some(rx) => rx.recv().await,
                        None => std::future::pending().await,
                    }
                } => {
                    if let Err(e) = self.send_message(msg).await {
                        error!("Error sending message: {}", e);
                        break;
                    }
                }
                _ = async {
                    if let Some(deadline) = keepalive_deadline {
                        tokio::time::sleep_until(deadline).await
                    } else {
                        std::future::pending().await
                    }
                }, if keepalive_deadline.is_some() => {
                    warn!(
                        "Keepalive timeout for client '{:?}' ({}s inactive)",
                        self.client_id,
                        self.keep_alive
                    );
                    break;
                }
                _ = shutdown_token.cancelled() => {
                    debug!("Shutdown signal received, closing session");
                    self.will_message = None;
                    break;
                }
            }
        }

        self.cleanup().await;
        Ok(())
    }

    async fn cleanup(&mut self) {
        if let Some(client_id) = &self.client_id {
            if let Some(will) = &self.will_message {
                if let Err(e) = self.execute_will(will).await {
                    error!(
                        "Failed to execute Last Will Testament for client '{}': {}",
                        client_id, e
                    );
                }
            }
            self.state.unregister_client(client_id).await;

            let session_state = SessionState {
                clean_session: self.clean_session,
                in_flight_messages: self
                    .pending_acks
                    .iter()
                    .map(|(pid, qos_msg)| {
                        (
                            *pid,
                            crate::broker::state::InFlightMessage {
                                message: Arc::clone(&qos_msg.1),
                                qos: qos_msg.0,
                            },
                        )
                    })
                    .collect(),
            };

            if !self.clean_session {
                self.state
                    .store_session_state(client_id.clone(), session_state)
                    .await;
            }

            debug!("Unregistered client: {}", client_id);
        }
    }

    async fn execute_will(&self, will: &WillInfo) -> Result<(), MqttError> {
        debug!(
            "Executing Last Will Testament for client: {} to topic: {}",
            self.client_id.as_ref().unwrap(),
            will.topic
        );

        let message = Arc::new(Message {
            topic: will.topic.clone(),
            payload: will.message.clone(),
            qos: will.qos,
            retain: will.retain,
        });

        if will.retain {
            self.state
                .store_retained(will.topic.clone(), Arc::clone(&message))
                .await;
        }

        self.router.route_message(&will.topic, message).await;
        Ok(())
    }

    async fn read_packet(&mut self) -> Result<Option<Packet>, MqttError> {
        if self.read_buf.len() > self.max_read_buffer_size {
            error!(
                "Read buffer exceeded {} bytes, clearing and disconnecting",
                self.max_read_buffer_size
            );
            self.read_buf.clear();
            return Err(MqttError::MalformedPacket);
        }

        let n = self.stream.read_buf(&mut self.read_buf).await?;

        if n == 0 {
            return Ok(None);
        }

        trace!("Read {} bytes, buffer size: {}", n, self.read_buf.len());

        let result = Packet::decode(&mut self.read_buf);
        match result {
            Ok(Some(packet)) => {
                self.incomplete_packet_attempts = 0;
                Ok(Some(packet))
            }
            Ok(None) => {
                self.incomplete_packet_attempts += 1;
                if self.incomplete_packet_attempts > self.max_packet_errors {
                    error!(
                        "Too many incomplete packet attempts ({}), clearing buffer",
                        self.incomplete_packet_attempts
                    );
                    self.read_buf.clear();
                    self.incomplete_packet_attempts = 0;
                    return Err(MqttError::MalformedPacket);
                }
                Ok(None)
            }
            Err(ref e) => {
                match e {
                    MqttError::MalformedPacket
                    | MqttError::InvalidPacketType(_)
                    | MqttError::InvalidProtocol(_) => {
                        debug!("Malformed packet, clearing buffer: {}", e);
                        self.read_buf.clear();
                        self.incomplete_packet_attempts = 0;
                    }
                    _ => {
                        debug!("Packet decode error (keeping buffer): {}", e);
                        self.incomplete_packet_attempts += 1;
                        if self.incomplete_packet_attempts > self.max_packet_errors {
                            error!(
                                "Too many decode errors ({}), clearing buffer",
                                self.incomplete_packet_attempts
                            );
                            self.read_buf.clear();
                            self.incomplete_packet_attempts = 0;
                            return Err(MqttError::MalformedPacket);
                        }
                    }
                }
                result
            }
        }
    }

    async fn handle_packet(&mut self, packet: Packet) -> Result<(), MqttError> {
        match packet {
            Packet::Connect {
                client_id,
                clean_session,
                keep_alive,
                username,
                password,
                will,
            } => {
                self.handle_connect(
                    client_id,
                    clean_session,
                    keep_alive,
                    username,
                    password,
                    will,
                )
                .await
            }
            Packet::Publish {
                topic,
                qos,
                retain,
                payload,
                packet_id,
            } => {
                self.handle_publish(topic, qos, retain, payload, packet_id)
                    .await
            }
            Packet::Subscribe { packet_id, topics } => {
                self.handle_subscribe(packet_id, topics).await
            }
            Packet::Unsubscribe { packet_id, topics } => {
                self.handle_unsubscribe(packet_id, topics).await
            }
            Packet::PingReq => {
                debug!("PINGREQ");
                self.last_activity = tokio::time::Instant::now();
                self.update_keepalive_deadline();
                self.send_packet(Packet::PingResp).await
            }
            Packet::PubRel { packet_id } => {
                debug!("PUBREL packet_id={}", packet_id);
                if let Some(message) = self.qos2_messages.remove(&packet_id) {
                    self.router
                        .route_message(&message.topic, Arc::clone(&message))
                        .await;
                }
                self.send_packet(Packet::PubComp { packet_id }).await
            }
            Packet::PubComp { packet_id } | Packet::PubAck { packet_id } => {
                debug!("PUBCOMP/PUBACK packet_id={}", packet_id);
                self.in_flight_packet_ids.remove(&packet_id);
                self.pending_acks.remove(&packet_id);
                if let Some(client_id) = &self.client_id {
                    self.state
                        .remove_in_flight_message(client_id, packet_id)
                        .await;
                }
                Ok(())
            }
            Packet::PubRec { packet_id } => {
                debug!("PUBREC packet_id={}", packet_id);
                if let Some(message) = self.qos2_messages.get(&packet_id) {
                    if self.client_id.is_some() && !self.clean_session {
                        self.pending_acks
                            .insert(packet_id, (message.qos, Arc::clone(message)));
                    }
                }
                self.send_packet(Packet::PubRel { packet_id }).await
            }
            Packet::Disconnect => {
                debug!("DISCONNECT");
                self.will_message = None;
                Ok(())
            }
            _ => {
                warn!("Unhandled packet type: {:?}", packet);
                Ok(())
            }
        }
    }

    async fn handle_connect(
        &mut self,
        client_id: String,
        clean_session: bool,
        keep_alive: u16,
        username: Option<String>,
        password: Option<String>,
        will: Option<crate::protocol::packet::WillMessage>,
    ) -> Result<(), MqttError> {
        debug!(
            "CONNECT from client_id={}, clean_session={}, keep_alive={}, username={:?}",
            client_id, clean_session, keep_alive, username
        );

        if !validate_client_id(&client_id) && !clean_session {
            warn!("Invalid client ID: must be 1-23 characters or clean session must be set");
            self.send_packet(Packet::ConnAck {
                session_present: false,
                return_code: 2,
            })
            .await?;
            return Err(MqttError::MalformedPacket);
        }

        if !self.authenticate(&username, &password) {
            warn!(
                "Authentication failed for client '{}' with username '{:?}'",
                client_id, username
            );
            self.send_packet(Packet::ConnAck {
                session_present: false,
                return_code: 4,
            })
            .await?;
            return Err(MqttError::NotAuthorized(
                "Invalid username or password".to_string(),
            ));
        }

        self.username = username;
        self.setup_will(will)?;
        self.clean_session = clean_session;
        self.keep_alive = keep_alive;
        self.last_activity = tokio::time::Instant::now();
        self.update_keepalive_deadline();

        let actual_client_id = if client_id.is_empty() {
            Uuid::now_v7().to_string()
        } else {
            client_id.clone()
        };

        let (tx, rx) = mpsc::channel(self.buffer_size);
        self.message_rx = Some(rx);
        self.state
            .register_client(actual_client_id.clone(), tx)
            .await;
        self.client_id = Some(actual_client_id.clone());

        if !clean_session {
            if let Some(session_state) = self.state.get_session_state(&actual_client_id).await {
                self.in_flight_packet_ids.clear();
                let messages_to_resend: Vec<_> =
                    session_state.in_flight_messages.values().cloned().collect();
                for inflight in messages_to_resend {
                    let msg = &inflight.message;
                    let qos = inflight.qos;
                    if qos != QoS::AtMostOnce {
                        if let Some(new_packet_id) = self.get_next_packet_id() {
                            self.pending_acks
                                .insert(new_packet_id, (qos, Arc::clone(msg)));
                            let packet = Packet::Publish {
                                topic: msg.topic.clone(),
                                qos,
                                retain: msg.retain,
                                payload: msg.payload.clone(),
                                packet_id: Some(new_packet_id),
                            };
                            self.send_packet(packet).await?;
                        } else {
                            warn!(
                            "Cannot resend in-flight message: packet IDs exhausted for client '{:?}'",
                            self.client_id
                        );
                        }
                    }
                }
            }
        }

        self.send_packet(Packet::ConnAck {
            session_present: false,
            return_code: 0,
        })
        .await?;

        debug!(
            "Client '{}' connected successfully (username: {:?})",
            client_id, self.username
        );
        Ok(())
    }

    fn authenticate(&self, username: &Option<String>, password: &Option<String>) -> bool {
        if !self.auth_manager.is_enabled() {
            return true;
        }
        self.auth_manager
            .authenticate(username.as_deref(), password.as_deref())
    }

    fn update_keepalive_deadline(&mut self) {
        if self.keep_alive > 0 {
            let timeout = tokio::time::Duration::from_secs_f64(self.keep_alive as f64 * 1.5);
            self.keepalive_deadline = Some(self.last_activity + timeout);
        } else {
            self.keepalive_deadline = None;
        }
    }

    fn setup_will(
        &mut self,
        will: Option<crate::protocol::packet::WillMessage>,
    ) -> Result<(), MqttError> {
        if let Some(will_props) = will {
            let will_topic_str = String::from_utf8_lossy(&will_props.topic).to_string();
            validate_topic_name(&will_topic_str)?;

            self.will_message = Some(WillInfo {
                topic: will_topic_str.clone(),
                message: will_props.message,
                qos: will_props.qos,
                retain: will_props.retain,
            });
            debug!(
                "Last Will Testament configured for topic: {}",
                will_topic_str
            );
        }
        Ok(())
    }

    async fn handle_publish(
        &mut self,
        topic: String,
        qos: QoS,
        retain: bool,
        payload: bytes::Bytes,
        packet_id: Option<u16>,
    ) -> Result<(), MqttError> {
        trace!(
            "PUBLISH to topic={}, qos={:?}, retain={}, payload_len={}",
            topic,
            qos,
            retain,
            payload.len()
        );

        validate_topic_name(&topic)?;

        if self.auth_manager.is_enabled() {
            // Username must be Some at this point since auth passed during CONNECT
            let username = self
                .username
                .as_deref()
                .expect("Username should be set after authentication");
            if !self.auth_manager.can_publish(username, &topic) {
                warn!(
                    "Unauthorized publish attempt by user '{}' to topic '{}'",
                    username, topic
                );
                return Err(MqttError::NotAuthorized(format!(
                    "Not authorized to publish to '{}'",
                    topic
                )));
            }
        }

        let message = Arc::new(Message {
            topic: topic.clone(),
            payload: payload.clone(),
            qos,
            retain,
        });

        if retain {
            if payload.is_empty() {
                // Per MQTT 3.1.1 spec: empty payload with retain flag deletes retained message
                self.state.delete_retained(&topic).await;
            } else {
                self.state
                    .store_retained(topic.clone(), Arc::clone(&message))
                    .await;
            }
        }

        match qos {
            QoS::AtMostOnce => {
                self.router.route_message(&topic, message).await;
                Ok(())
            }
            QoS::AtLeastOnce => {
                self.router.route_message(&topic, message).await;
                if let Some(pid) = packet_id {
                    self.send_packet(Packet::PubAck { packet_id: pid }).await
                } else {
                    Ok(())
                }
            }
            QoS::ExactlyOnce => {
                if let Some(pid) = packet_id {
                    self.qos2_messages.insert(pid, Arc::clone(&message));
                    self.send_packet(Packet::PubRec { packet_id: pid }).await
                } else {
                    Ok(())
                }
            }
        }
    }

    async fn handle_subscribe(
        &mut self,
        packet_id: u16,
        topics: Vec<(String, QoS)>,
    ) -> Result<(), MqttError> {
        debug!("SUBSCRIBE packet_id={}, topics={:?}", packet_id, topics);

        let mut return_codes = BytesMut::new();
        let client_id = match &self.client_id {
            Some(id) => id.clone(),
            None => return Ok(()),
        };

        let username = self.username.clone().unwrap_or_default();

        for (topic, qos) in &topics {
            if let Err(e) = validate_topic_filter(topic) {
                warn!("Invalid topic filter in SUBSCRIBE: {} - {}", topic, e);
                return_codes.put_u8(128);
                continue;
            }

            let qos_value = *qos as u8;
            if qos_value > 2 {
                warn!(
                    "Invalid QoS value {} in SUBSCRIBE, rejecting subscription",
                    qos_value
                );
                return_codes.put_u8(128);
                continue;
            }

            if self.auth_manager.is_enabled() && !self.auth_manager.can_subscribe(&username, topic)
            {
                warn!(
                    "Unauthorized subscribe attempt by user '{}' to topic '{}'",
                    username, topic
                );
                return_codes.put_u8(128);
                continue;
            }

            self.state
                .add_subscription(topic.clone(), client_id.clone())
                .await;
            self.send_retained_messages(topic).await;

            return_codes.put_u8(qos_value);
        }

        self.send_packet(Packet::SubAck {
            packet_id,
            return_codes,
        })
        .await
    }

    async fn send_retained_messages(&mut self, topic: &str) {
        let retained_messages = self.state.get_matching_retained(topic).await;
        for retained in retained_messages {
            let packet_id = if retained.qos != QoS::AtMostOnce {
                self.get_next_packet_id()
            } else {
                None
            };

            if retained.qos != QoS::AtMostOnce && packet_id.is_none() {
                warn!(
                    "Cannot send retained message: packet IDs exhausted for client '{:?}'",
                    self.client_id
                );
                continue;
            }

            let packet = Packet::Publish {
                topic: retained.topic.clone(),
                qos: retained.qos,
                retain: retained.retain,
                payload: retained.payload.clone(),
                packet_id,
            };

            let mut temp_buf = BytesMut::new();
            packet.encode(&mut temp_buf);

            if self.write_buf.len() + temp_buf.len() > self.max_retained_buffer_size {
                warn!(
                    "Retained messages buffer would exceed {} bytes, stopping early",
                    self.max_retained_buffer_size
                );
                break;
            }

            self.write_buf.extend_from_slice(&temp_buf);
        }

        if !self.write_buf.is_empty() {
            if let Err(e) = self.stream.write_all(&self.write_buf).await {
                warn!("Failed to send retained messages: {}", e);
            }
            self.write_buf.clear();
        }
    }

    async fn handle_unsubscribe(
        &mut self,
        packet_id: u16,
        topics: Vec<String>,
    ) -> Result<(), MqttError> {
        debug!("UNSUBSCRIBE packet_id={}, topics={:?}", packet_id, topics);

        if let Some(client_id) = &self.client_id {
            for topic in topics {
                if let Err(e) = validate_topic_filter(&topic) {
                    warn!("Invalid topic filter in UNSUBSCRIBE: {} - {}", topic, e);
                }
                self.state.remove_subscription(&topic, client_id).await;
            }
        }

        self.send_packet(Packet::UnsubAck { packet_id }).await
    }

    async fn send_packet(&mut self, packet: Packet) -> Result<(), MqttError> {
        let mut buf = BytesMut::with_capacity(self.write_buf.capacity());
        packet.encode(&mut buf);
        self.stream.write_all(&buf).await?;
        Ok(())
    }

    fn get_next_packet_id(&mut self) -> Option<u16> {
        for _ in 0..65535 {
            let id = self.next_packet_id;
            self.next_packet_id = self.next_packet_id.wrapping_add(1);
            if self.next_packet_id == 0 {
                self.next_packet_id = 1;
            }

            if !self.in_flight_packet_ids.contains(&id) {
                self.in_flight_packet_ids.insert(id);
                return Some(id);
            }
        }

        error!(
            "All packet IDs are exhausted for client '{:?}'. Cannot send more messages.",
            self.client_id
        );
        None
    }

    async fn send_message(&mut self, message: Arc<Message>) -> Result<(), MqttError> {
        let packet_id = if message.qos != QoS::AtMostOnce {
            self.get_next_packet_id()
        } else {
            None
        };

        if message.qos != QoS::AtMostOnce && packet_id.is_none() {
            error!(
                "Cannot send message to client '{:?}': packet IDs exhausted",
                self.client_id
            );
            return Err(MqttError::Disconnected);
        }

        if let (Some(client_id), Some(pid)) = (&self.client_id, packet_id) {
            if message.qos != QoS::AtMostOnce && !self.clean_session {
                self.state
                    .add_in_flight_message(client_id, pid, message.clone(), message.qos)
                    .await;
                self.pending_acks
                    .insert(pid, (message.qos, Arc::clone(&message)));
            }
        }

        let packet = Packet::Publish {
            topic: message.topic.clone(),
            qos: message.qos,
            retain: message.retain,
            payload: message.payload.clone(),
            packet_id,
        };

        self.send_packet(packet).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::auth::AuthManager;
    use crate::broker::state::BrokerState;
    use crate::protocol::types::QoS;
    use bytes::Bytes;
    use std::sync::Arc;
    use tokio::net::TcpListener;
    use tokio_util::sync::CancellationToken;

    #[tokio::test]
    async fn test_qos2_message_tracking_on_pubrec() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let state = BrokerState::new();
        let auth_manager = AuthManager::new();
        let shutdown_token = CancellationToken::new();

        tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut session = Session::new(
                stream,
                state,
                1024,
                10 * 1024 * 1024,
                1024 * 1024,
                100,
                5,
                auth_manager,
                shutdown_token,
            );

            let client_id = "test_client".to_string();
            let message = Arc::new(Message {
                topic: "test/topic".to_string(),
                payload: Bytes::from("test payload"),
                qos: QoS::ExactlyOnce,
                retain: false,
            });

            let packet_id = 1u16;
            session
                .qos2_messages
                .insert(packet_id, Arc::clone(&message));
            session.client_id = Some(client_id.clone());
            session.clean_session = false;

            let pubrec = Packet::PubRec { packet_id };
            let _ = session.handle_packet(pubrec).await;

            assert!(
                session.pending_acks.contains_key(&packet_id),
                "QoS 2 message should be tracked in pending_acks after PUBREC"
            );

            let (_, tracked_message) = session.pending_acks.get(&packet_id).unwrap();
            assert_eq!(tracked_message.topic, message.topic);
            assert_eq!(tracked_message.qos, message.qos);
        });

        let _ = TcpStream::connect(addr).await.unwrap();
    }

    #[tokio::test]
    async fn test_qos2_message_not_tracked_with_clean_session() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let state = BrokerState::new();
        let auth_manager = AuthManager::new();
        let shutdown_token = CancellationToken::new();

        let handle = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut session = Session::new(
                stream,
                state,
                1024,
                10 * 1024 * 1024,
                1024 * 1024,
                100,
                5,
                auth_manager,
                shutdown_token,
            );

            let client_id = "test_client".to_string();
            let message = Arc::new(Message {
                topic: "test/topic".to_string(),
                payload: Bytes::from("test payload"),
                qos: QoS::ExactlyOnce,
                retain: false,
            });

            let packet_id = 1u16;
            session
                .qos2_messages
                .insert(packet_id, Arc::clone(&message));
            session.client_id = Some(client_id);
            session.clean_session = true;

            let pubrec = Packet::PubRec { packet_id };
            let _ = session.handle_packet(pubrec).await;

            assert!(
                !session.pending_acks.contains_key(&packet_id),
                "QoS 2 message should NOT be tracked in pending_acks when clean_session is true"
            );
        });

        let _ = TcpStream::connect(addr).await.unwrap();
        handle.await.unwrap();
    }

    #[tokio::test]
    async fn test_session_new() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();

        let state = BrokerState::new();
        let auth_manager = AuthManager::new();
        let shutdown_token = CancellationToken::new();

        let stream = std::net::TcpStream::connect(addr).unwrap();
        stream.set_nonblocking(true).unwrap();
        let stream = TcpStream::from_std(stream).unwrap();

        let session = Session::new(
            stream,
            state,
            1024,
            10 * 1024 * 1024,
            1024 * 1024,
            100,
            5,
            auth_manager,
            shutdown_token,
        );

        assert!(session.client_id.is_none());
        assert!(session.clean_session);
        assert!(session.in_flight_packet_ids.is_empty());
        assert!(session.qos2_messages.is_empty());
        assert!(session.pending_acks.is_empty());
    }

    #[tokio::test]
    async fn test_update_keepalive_deadline() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let state = BrokerState::new();
        let auth_manager = AuthManager::new();
        let shutdown_token = CancellationToken::new();

        let handle = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut session = Session::new(
                stream,
                state,
                1024,
                10 * 1024 * 1024,
                1024 * 1024,
                100,
                5,
                auth_manager,
                shutdown_token,
            );

            session.keep_alive = 30;
            session.last_activity = tokio::time::Instant::now();

            assert!(session.keepalive_deadline.is_none());

            session.update_keepalive_deadline();

            assert!(session.keepalive_deadline.is_some());
            let deadline = session.keepalive_deadline.unwrap();
            let expected = session.last_activity + tokio::time::Duration::from_secs_f64(30.0 * 1.5);
            assert_eq!(deadline, expected);
        });

        let _ = TcpStream::connect(addr).await.unwrap();
        handle.await.unwrap();
    }

    #[tokio::test]
    async fn test_update_keepalive_deadline_zero() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let state = BrokerState::new();
        let auth_manager = AuthManager::new();
        let shutdown_token = CancellationToken::new();

        let handle = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut session = Session::new(
                stream,
                state,
                1024,
                10 * 1024 * 1024,
                1024 * 1024,
                100,
                5,
                auth_manager,
                shutdown_token,
            );

            session.keep_alive = 0;

            assert!(session.keepalive_deadline.is_none());

            session.update_keepalive_deadline();

            assert!(session.keepalive_deadline.is_none());
        });

        let _ = TcpStream::connect(addr).await.unwrap();
        handle.await.unwrap();
    }

    #[tokio::test]
    async fn test_authenticate_disabled() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();

        let state = BrokerState::new();
        let auth_manager = AuthManager::new();
        let shutdown_token = CancellationToken::new();

        let stream = std::net::TcpStream::connect(addr).unwrap();
        stream.set_nonblocking(true).unwrap();
        let stream = TcpStream::from_std(stream).unwrap();

        let session = Session::new(
            stream,
            state,
            1024,
            10 * 1024 * 1024,
            1024 * 1024,
            100,
            5,
            auth_manager,
            shutdown_token,
        );

        assert!(session.authenticate(&None, &None));
        assert!(session.authenticate(&Some("user".to_string()), &Some("pass".to_string())));
    }

    #[tokio::test]
    async fn test_authenticate_enabled_valid() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();

        let state = BrokerState::new();
        let auth_manager = AuthManager::from_file("example-auth.json").unwrap();
        let shutdown_token = CancellationToken::new();

        let stream = std::net::TcpStream::connect(addr).unwrap();
        stream.set_nonblocking(true).unwrap();
        let stream = TcpStream::from_std(stream).unwrap();

        let session = Session::new(
            stream,
            state,
            1024,
            10 * 1024 * 1024,
            1024 * 1024,
            100,
            5,
            auth_manager,
            shutdown_token,
        );

        assert!(session.authenticate(&Some("admin".to_string()), &Some("admin123".to_string())));
    }

    #[tokio::test]
    async fn test_authenticate_enabled_invalid_password() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();

        let state = BrokerState::new();
        let auth_manager = AuthManager::from_file("example-auth.json").unwrap();
        let shutdown_token = CancellationToken::new();

        let stream = std::net::TcpStream::connect(addr).unwrap();
        stream.set_nonblocking(true).unwrap();
        let stream = TcpStream::from_std(stream).unwrap();

        let session = Session::new(
            stream,
            state,
            1024,
            10 * 1024 * 1024,
            1024 * 1024,
            100,
            5,
            auth_manager,
            shutdown_token,
        );

        assert!(!session.authenticate(&Some("admin".to_string()), &Some("wrong".to_string())));
    }

    #[tokio::test]
    async fn test_authenticate_enabled_unknown_user() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();

        let state = BrokerState::new();
        let auth_manager = AuthManager::from_file("example-auth.json").unwrap();
        let shutdown_token = CancellationToken::new();

        let stream = std::net::TcpStream::connect(addr).unwrap();
        stream.set_nonblocking(true).unwrap();
        let stream = TcpStream::from_std(stream).unwrap();

        let session = Session::new(
            stream,
            state,
            1024,
            10 * 1024 * 1024,
            1024 * 1024,
            100,
            5,
            auth_manager,
            shutdown_token,
        );

        assert!(!session.authenticate(&Some("unknown".to_string()), &Some("pass".to_string())));
    }
}
