use crate::auth::AuthManager;
use crate::broker::router::Router;
use crate::broker::state::{BrokerState, SessionState};
use crate::error::MqttError;
use crate::protocol::packet::{Packet, validate_client_id, validate_topic_name};
use crate::protocol::types::{ClientId, Message, QoS};
use bytes::{BufMut, BytesMut};
use std::collections::HashSet;
use std::net::TcpStream as StdTcpStream;
use std::sync::Arc;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, trace, warn};
use uuid::Uuid;

/// Initial per-connection read/write buffer capacity. Buffers grow adaptively
/// while a connection is saturated and are released once a large message has
/// been handled, so idle and small-message clients stay cheap.
const INITIAL_IO_BUFFER: usize = 64;
/// Read buffers stop growing at this size; it is large enough to amortise
/// syscalls for typical MQTT traffic without costing idle clients memory.
const READ_IO_BUFFER_TARGET: usize = 16 * 1024;
/// Buffers larger than this are released after they drain.
const SHRINK_IO_BUFFER_THRESHOLD: usize = 64 * 1024;
/// Maximum number of outgoing messages coalesced into one socket write.
const MAX_BATCH_MESSAGES: usize = 64;
/// Maximum encoded bytes coalesced into one socket write.
const MAX_BATCH_BYTES: usize = 64 * 1024;
/// Maximum buffered inbound packets handled per drain pass before
/// returning to the `select!` loop. Bounds how long a pipelined burst
/// can delay outbound delivery and keepalive/park timer servicing.
const MAX_DRAIN_PER_PASS: usize = 64;
/// How long a connection with no subscriptions may sit idle before its
/// session is moved out of a Tokio task into the shared parking lot.
const PARK_IDLE_DELAY: std::time::Duration = std::time::Duration::from_millis(250);
/// Upper bound on queued messages per subscriber. This replaces the old
/// behaviour of sizing the queue from `buffer_size` (512 KiB pointers per
/// client) and keeps slow consumers from pinning unbounded memory.
const MAX_PENDING_MESSAGES: usize = 8192;

pub struct Session {
    client_id: Option<ClientId>,
    state: BrokerState,
    router: Router,
    stream: Option<TcpStream>,
    read_buf: BytesMut,
    write_buf: BytesMut,
    message_tx: Option<mpsc::Sender<Arc<Message>>>,
    message_rx: Option<mpsc::Receiver<Arc<Message>>>,
    next_packet_id: u16,
    qos: Option<Box<QosState>>,
    clean_session: bool,
    /// Generation claimed for this connection's client ID at CONNECT.
    /// `None` until CONNECT completes (or for manually built sessions).
    generation: Option<u64>,
    subscription_count: usize,
    keep_alive: u16,
    last_activity: tokio::time::Instant,
    keepalive_deadline: Option<tokio::time::Instant>,
    incomplete_packet_attempts: usize,
    will_message: Option<Box<WillInfo>>,
    auth_manager: AuthManager,
    username: Option<String>,
    shutdown_token: CancellationToken,
    buffer_size: usize,
    max_read_buffer_size: usize,
    max_retained_buffer_size: usize,
    max_packet_errors: usize,
}

pub(crate) struct WillInfo {
    topic: String,
    message: bytes::Bytes,
    qos: QoS,
    retain: bool,
}

/// QoS bookkeeping is only allocated once a client actually uses QoS 1/2.
/// Plain QoS 0 clients and completely idle connections never pay for these
/// three maps.
#[derive(Default)]
struct QosState {
    in_flight_packet_ids: HashSet<u16>,
    qos2_messages: std::collections::HashMap<u16, Arc<Message>>,
    pending_acks: std::collections::HashMap<u16, (QoS, Arc<Message>)>,
}

/// The small piece of a session that must survive while the connection is
/// parked. Shared broker state, auth and configuration live in the parking
/// task, not once per connection.
pub(crate) struct ParkedSession {
    pub(crate) stream: StdTcpStream,
    pub(crate) client_id: ClientId,
    /// Client-ID ownership generation claimed at CONNECT. A parked entry
    /// whose generation is no longer current must be dropped without
    /// resuming, expiring or cleaning up: a newer connection owns the ID.
    pub(crate) generation: u64,
    pub(crate) read_buf: BytesMut,
    pub(crate) keepalive_deadline: Option<tokio::time::Instant>,
    pub(crate) clean_session: bool,
    pub(crate) keep_alive: u16,
    pub(crate) will_message: Option<Box<WillInfo>>,
    pub(crate) username: Option<String>,
}

pub(crate) enum RunOutcome {
    Disconnected,
    Parked(ParkedSession),
}

pub(crate) fn will_from_packet(
    will: Option<crate::protocol::packet::WillMessage>,
) -> Result<Option<Box<WillInfo>>, MqttError> {
    let Some(will) = will else {
        return Ok(None);
    };
    let topic = String::from_utf8_lossy(&will.topic).to_string();
    validate_topic_name(&topic)?;
    Ok(Some(Box::new(WillInfo {
        topic,
        message: will.message,
        qos: will.qos,
        retain: will.retain,
    })))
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
        let router = Router::new(message_send_timeout as u64);
        Self {
            client_id: None,
            state,
            router,
            stream: Some(stream),
            read_buf: BytesMut::with_capacity(INITIAL_IO_BUFFER),
            write_buf: BytesMut::with_capacity(INITIAL_IO_BUFFER),
            message_tx: None,
            message_rx: None,
            next_packet_id: 1,
            qos: None,
            clean_session: true,
            generation: None,
            subscription_count: 0,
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

    #[inline]
    fn qos_mut(&mut self) -> &mut QosState {
        self.qos
            .get_or_insert_with(|| Box::new(QosState::default()))
    }

    pub(crate) async fn run(mut self: Box<Self>) -> Result<RunOutcome, MqttError> {
        let mut message_rx = None;
        let shutdown_token = self.shutdown_token.clone();

        let mut park_at = self.last_activity + PARK_IDLE_DELAY;

        'run: loop {
            if self.message_rx.is_some() && message_rx.is_none() {
                message_rx = self.message_rx.take();
            }

            // Drain complete packets already buffered without
            // re-entering `select!` per packet: each select iteration
            // recreates timer futures (keepalive/park deadlines) even
            // when the next packet is sitting in `read_buf`. Pipelined
            // publishers (one socket read carrying many packets) skip
            // that overhead entirely. The drain is bounded per pass
            // (`MAX_DRAIN_PER_PASS`) and services the outbound queue
            // between packets, so a self-subscribed publisher cannot
            // fill its own queue and then wait (inside routing) for
            // space that only this task can free, and queued deliveries
            // are never delayed by more than one packet's handling.
            let mut drained = 0;
            while crate::protocol::packet::has_complete_frame(&self.read_buf) {
                if drained >= MAX_DRAIN_PER_PASS {
                    break;
                }
                // CONNECT handled earlier in this drain may have
                // installed a receiver (persistent reconnect): adopt it
                // before servicing more packets, keeping an existing
                // local receiver when one is already installed.
                if message_rx.is_none() {
                    message_rx = self.message_rx.take();
                }
                // If the next buffered frame is DISCONNECT, discard the
                // will *before* the outbound write below: if that write
                // fails, cleanup must not publish a will the client
                // already cancelled by sending DISCONNECT.
                if self.read_buf.first().is_some_and(|b| b >> 4 == 14) {
                    self.will_message = None;
                }
                let first = match &mut message_rx {
                    Some(rx) => rx.try_recv().ok(),
                    None => None,
                };
                if let Some(first) = first
                    && let Err(e) = self.send_message_batch(first, &mut message_rx).await
                {
                    error!("Error sending message: {}", e);
                    break 'run;
                }
                drained += 1;
                match self.read_packet().await {
                    Ok(Some(packet)) => {
                        self.last_activity = tokio::time::Instant::now();
                        self.update_keepalive_deadline();
                        park_at = self.last_activity + PARK_IDLE_DELAY;
                        if let Err(e) = self.handle_packet(packet).await {
                            error!("Error handling packet: {}", e);
                            break 'run;
                        }
                    }
                    Ok(None) => {
                        debug!("Client disconnected");
                        break 'run;
                    }
                    Err(e) => {
                        error!("Error reading packet: {}", e);
                        break 'run;
                    }
                }
                if shutdown_token.is_cancelled() {
                    debug!("Shutdown signal received, closing session");
                    self.will_message = None;
                    break 'run;
                }
            }

            let keepalive_deadline = self.keepalive_deadline;

            tokio::select! {
                result = self.read_packet() => {
                    match result {
                        Ok(Some(packet)) => {
                            self.last_activity = tokio::time::Instant::now();
                            self.update_keepalive_deadline();
                            park_at = self.last_activity + PARK_IDLE_DELAY;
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
                    if let Err(e) = self.send_message_batch(msg, &mut message_rx).await {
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
                _ = tokio::time::sleep_until(park_at), if self.can_park() => {
                    let parked = self.into_parked().await;
                    return Ok(RunOutcome::Parked(parked));
                }
                _ = shutdown_token.cancelled() => {
                    debug!("Shutdown signal received, closing session");
                    self.will_message = None;
                    break;
                }
            }
        }

        Box::pin(self.cleanup()).await;
        Ok(RunOutcome::Disconnected)
    }

    #[inline]
    fn can_park(&self) -> bool {
        self.client_id.is_some()
            && self.subscription_count == 0
            && self.qos.is_none()
            && self.read_buf.is_empty()
    }

    async fn into_parked(mut self: Box<Self>) -> ParkedSession {
        if let (Some(client_id), Some(sender)) = (&self.client_id, &self.message_tx) {
            self.state.unregister_client(client_id, sender);
        }
        // No subscriber can target this client while parked, so the channel
        // is dropped and recreated on resume instead of being kept alive.
        self.message_tx = None;
        self.message_rx = None;
        let stream = self
            .stream
            .take()
            .expect("active session has a stream")
            .into_std()
            .expect("nonblocking tokio stream can be converted");
        ParkedSession {
            stream,
            client_id: self
                .client_id
                .take()
                .expect("parked session has a client id"),
            read_buf: BytesMut::new(),
            keepalive_deadline: self.keepalive_deadline,
            generation: self.generation.unwrap_or(0),
            clean_session: self.clean_session,
            keep_alive: self.keep_alive,
            will_message: self.will_message.take(),
            username: self.username.take(),
        }
    }

    /// Rebuild a session from a parked connection and re-register its message
    /// queue. The caller then runs it until it disconnects or parks again.
    /// Returns `None` when the parked entry no longer owns its client ID
    /// (a newer connection claimed the ID): the stream is dropped without
    /// registering, so the stale entry cannot evict the newer connection.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn resume(
        parked: ParkedSession,
        state: BrokerState,
        buffer_size: usize,
        max_read_buffer_size: usize,
        max_retained_buffer_size: usize,
        max_packet_errors: usize,
        message_send_timeout: usize,
        auth_manager: AuthManager,
        shutdown_token: CancellationToken,
    ) -> Option<Box<Self>> {
        let subscription_count = state.subscription_count(&parked.client_id);
        let (tx, rx) = mpsc::channel(buffer_size.clamp(16, MAX_PENDING_MESSAGES));
        // Generation check and sender registration are one atomic step
        // under the ownership lock; a stale parked entry fails here even
        // if it was superseded after any earlier check.
        if !state.register_client_with_generation(
            parked.client_id.clone(),
            tx.clone(),
            parked.generation,
        ) {
            debug!(
                "Dropping stale parked session for '{}' (generation {} superseded)",
                parked.client_id, parked.generation
            );
            return None;
        }
        parked
            .stream
            .set_nonblocking(true)
            .expect("parked stream is nonblocking");
        let stream = TcpStream::from_std(parked.stream).expect("parked stream is valid");
        Some(Box::new(Self {
            client_id: Some(parked.client_id),
            state,
            router: Router::new(message_send_timeout as u64),
            stream: Some(stream),
            read_buf: parked.read_buf,
            write_buf: BytesMut::with_capacity(INITIAL_IO_BUFFER),
            message_tx: Some(tx),
            message_rx: Some(rx),
            next_packet_id: 1,
            qos: None,
            clean_session: parked.clean_session,
            generation: Some(parked.generation),
            subscription_count,
            keep_alive: parked.keep_alive,
            last_activity: tokio::time::Instant::now(),
            keepalive_deadline: parked.keepalive_deadline,
            incomplete_packet_attempts: 0,
            will_message: parked.will_message,
            auth_manager,
            username: parked.username,
            shutdown_token,
            buffer_size,
            max_read_buffer_size,
            max_retained_buffer_size,
            max_packet_errors,
        }))
    }

    /// Build a session with bytes that have already been read from the
    /// socket. The parking handshake uses this when a client needs the full
    /// CONNECT path (for example, a persistent session with queued messages).
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn from_raw(
        stream: TcpStream,
        read_buf: BytesMut,
        claimed_generation: u64,
        state: BrokerState,
        buffer_size: usize,
        max_read_buffer_size: usize,
        max_retained_buffer_size: usize,
        max_packet_errors: usize,
        message_send_timeout: usize,
        auth_manager: AuthManager,
        shutdown_token: CancellationToken,
    ) -> Box<Self> {
        let mut session = Self::new(
            stream,
            state,
            buffer_size,
            max_read_buffer_size,
            max_retained_buffer_size,
            max_packet_errors,
            message_send_timeout,
            auth_manager,
            shutdown_token,
        );
        session.read_buf = read_buf;
        // Generation already claimed by the parking handshake for this
        // CONNECT; handle_connect validates it instead of claiming again.
        session.generation = Some(claimed_generation);
        Box::new(session)
    }

    /// Run the normal disconnect cleanup for a parked session. Used for
    /// keepalive expiry and EOF while parked.
    pub(crate) async fn cleanup_parked(mut self: Box<Self>, suppress_will: bool) {
        if suppress_will {
            self.will_message = None;
        }
        Box::pin(self.cleanup()).await;
    }

    async fn cleanup(&mut self) {
        if let Some(client_id) = &self.client_id {
            if let Some(will) = &self.will_message
                && let Err(e) = Box::pin(self.execute_will(will)).await
            {
                error!(
                    "Failed to execute Last Will Testament for client '{}': {}",
                    client_id, e
                );
            }
            // Subscriptions are keyed by client ID, not by session: only
            // remove them when this session still owns the ID. The
            // generation-conditional removal revalidates ownership under
            // the subscriptions lock at mutation time, so a takeover that
            // registered after `unregister_client` above cannot lose its
            // subscriptions to this cleanup. Sessions without a generation
            // (manually built) fall back to the sender-ownership check.
            let owns_client = match &self.message_tx {
                Some(sender) => self.state.unregister_client(client_id, sender),
                None => false,
            };
            if self.clean_session {
                match self.generation {
                    Some(generation) => {
                        self.state
                            .remove_client_subscriptions_if_current(client_id, generation);
                    }
                    None if owns_client => {
                        self.state.remove_client_subscriptions(client_id);
                    }
                    None => {}
                }
            }

            let session_state = SessionState {
                clean_session: self.clean_session,
                in_flight_messages: self
                    .qos
                    .as_ref()
                    .map(|qos| {
                        qos.pending_acks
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
                            .collect()
                    })
                    .unwrap_or_default(),
            };

            // Commit persistent state only if this session is still the
            // current generation owner at commit time (atomic check inside
            // `store_session_state_if_current`); a stale snapshot must not
            // overwrite a newer connection's in-flight state.
            if !self.clean_session {
                self.state.store_session_state_if_current(
                    client_id.clone(),
                    self.generation,
                    session_state,
                );
            }

            if let Some(generation) = self.generation {
                self.state.release_client_generation(client_id, generation);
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
            topic: Arc::from(will.topic.as_str()),
            payload: will.message.clone(),
            qos: will.qos,
            retain: will.retain,
        });

        if will.retain {
            self.state
                .store_retained(Arc::clone(&message.topic), Arc::clone(&message))
                .await;
        }

        self.router
            .route_message(&self.state, &will.topic, message, self.message_tx.as_ref())
            .await;
        Ok(())
    }

    async fn read_packet(&mut self) -> Result<Option<Packet>, MqttError> {
        // Count only reads that leave no complete packet behind. This
        // flag is local to one call: when the caller's `select!` drops and
        // recreates this future (e.g. fan-out delivery wins the select),
        // the decode at the top runs again on an unchanged buffer and
        // must not be counted as another incomplete attempt.
        let mut read_since_last_decode = false;
        loop {
            // Reject an oversized frame by its declared length before
            // decoding it, even when the whole frame is already buffered
            // (e.g. carried in from a parked session). The check is
            // per-frame: several in-limit packets in one read still pass.
            if let Some(remaining) = crate::protocol::packet::frame_remaining_length(&self.read_buf)
                && remaining > self.max_read_buffer_size
            {
                error!(
                    "Frame remaining length {} exceeded {} bytes, clearing buffer",
                    remaining, self.max_read_buffer_size
                );
                self.read_buf.clear();
                self.incomplete_packet_attempts = 0;
                return Err(MqttError::MalformedPacket);
            }

            // Always drain a complete packet that is already buffered before
            // reading from the socket. The previous implementation read first,
            // so a fast publisher could keep appending data that had not been
            // decoded yet until the read buffer limit was hit.
            match Packet::decode(&mut self.read_buf) {
                Ok(Some(packet)) => {
                    self.incomplete_packet_attempts = 0;
                    self.shrink_read_buffer();
                    return Ok(Some(packet));
                }
                Ok(None) => {
                    // Count this attempt only if a read since the previous
                    // decode still left no complete packet. Checking here
                    // (after decode) means a packet that completed on that
                    // read is accepted above instead of being rejected by
                    // a cap counted before decoding it.
                    if read_since_last_decode {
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
                    }
                }
                Err(e) => {
                    match &e {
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
                    return Err(e);
                }
            }

            if self.read_buf.len() > self.max_read_buffer_size {
                error!(
                    "Read buffer exceeded {} bytes, clearing and disconnecting",
                    self.max_read_buffer_size
                );
                self.read_buf.clear();
                return Err(MqttError::MalformedPacket);
            }

            // Make sure the buffer can absorb whatever the socket delivers.
            // `read_buf` grows itself when full; we grow it explicitly while a
            // connection is saturated so steady-state traffic amortises reads
            // over a useful chunk instead of paying a syscall per packet.
            let cap_before = self.read_buf.capacity();

            let n = self
                .stream
                .as_mut()
                .expect("active session has a stream")
                .read_buf(&mut self.read_buf)
                .await?;

            if n == 0 {
                return Ok(None);
            }
            read_since_last_decode = true;

            if self.read_buf.len() == cap_before && cap_before < READ_IO_BUFFER_TARGET {
                self.read_buf.reserve(cap_before.max(64));
            }

            trace!("Read {} bytes, buffer size: {}", n, self.read_buf.len());
        }
    }

    #[inline]
    fn shrink_read_buffer(&mut self) {
        if self.read_buf.is_empty() && self.read_buf.capacity() > SHRINK_IO_BUFFER_THRESHOLD {
            self.read_buf = BytesMut::with_capacity(INITIAL_IO_BUFFER);
        }
    }

    #[inline]
    fn shrink_write_buffer(&mut self) {
        if self.write_buf.is_empty() && self.write_buf.capacity() > SHRINK_IO_BUFFER_THRESHOLD {
            self.write_buf = BytesMut::with_capacity(INITIAL_IO_BUFFER);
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
                Box::pin(self.handle_connect(
                    client_id,
                    clean_session,
                    keep_alive,
                    username,
                    password,
                    will,
                ))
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
                Box::pin(self.handle_subscribe(packet_id, topics)).await
            }
            Packet::Unsubscribe { packet_id, topics } => {
                Box::pin(self.handle_unsubscribe(packet_id, topics)).await
            }
            Packet::PingReq => {
                debug!("PINGREQ");
                self.last_activity = tokio::time::Instant::now();
                self.update_keepalive_deadline();
                self.send_packet(Packet::PingResp).await
            }
            Packet::PubRel { packet_id } => {
                debug!("PUBREL packet_id={}", packet_id);
                if let Some(message) = self
                    .qos
                    .as_mut()
                    .and_then(|qos| qos.qos2_messages.remove(&packet_id))
                {
                    self.router
                        .route_message(
                            &self.state,
                            &message.topic,
                            Arc::clone(&message),
                            self.message_tx.as_ref(),
                        )
                        .await;
                }
                self.send_packet(Packet::PubComp { packet_id }).await
            }
            Packet::PubComp { packet_id } | Packet::PubAck { packet_id } => {
                debug!("PUBCOMP/PUBACK packet_id={}", packet_id);
                if let Some(qos) = self.qos.as_deref_mut() {
                    qos.in_flight_packet_ids.remove(&packet_id);
                    qos.pending_acks.remove(&packet_id);
                }
                if let Some(client_id) = &self.client_id {
                    self.state.remove_in_flight_message(client_id, packet_id);
                }
                Ok(())
            }
            Packet::PubRec { packet_id } => {
                debug!("PUBREC packet_id={}", packet_id);
                if self.client_id.is_some()
                    && !self.clean_session
                    && let Some(qos) = self.qos.as_deref_mut()
                {
                    let pending = qos
                        .qos2_messages
                        .get(&packet_id)
                        .map(|message| (message.qos, Arc::clone(message)));
                    if let Some((message_qos, message)) = pending {
                        qos.pending_acks.insert(packet_id, (message_qos, message));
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

        let actual_client_id = if client_id.is_empty() {
            Uuid::now_v7().to_string()
        } else {
            client_id.clone()
        };

        // Raw promotion (persistent session) arrives with the generation
        // the parking handshake already claimed for this CONNECT. If it is
        // no longer current, abort before setting up the will so this
        // stale connection cannot publish it or disturb the newer owner;
        // do not claim the ID again. Fresh connections claim below.
        if let Some(generation) = self.generation
            && !self
                .state
                .client_generation_is_current(&actual_client_id, generation)
        {
            warn!(
                "CONNECT for '{}' superseded before it could register; dropping",
                actual_client_id
            );
            return Err(MqttError::MalformedPacket);
        }

        self.username = username;
        self.setup_will(will)?;
        self.clean_session = clean_session;
        self.keep_alive = keep_alive;
        self.last_activity = tokio::time::Instant::now();
        self.update_keepalive_deadline();

        let generation = match self.generation {
            Some(generation) => generation,
            None => {
                // Claim ownership of this client ID. Any parked entry for
                // the same ID now holds a stale generation and will be
                // dropped instead of resuming over this connection.
                let generation = self.state.claim_client_generation(&actual_client_id);
                self.generation = Some(generation);
                generation
            }
        };

        if clean_session {
            self.state
                .remove_client_subscriptions_if_current(&actual_client_id, generation);
        }
        self.subscription_count = self.state.subscription_count(&actual_client_id);

        let (tx, rx) = mpsc::channel(self.buffer_size.clamp(16, MAX_PENDING_MESSAGES));
        self.message_tx = Some(tx.clone());
        self.message_rx = Some(rx);
        if !self
            .state
            .register_client_with_generation(actual_client_id.clone(), tx, generation)
        {
            warn!(
                "CONNECT for '{}' superseded during registration; dropping",
                actual_client_id
            );
            return Err(MqttError::MalformedPacket);
        }
        self.client_id = Some(actual_client_id.clone());

        if !clean_session
            && let Some(session_state) = self.state.get_session_state(&actual_client_id)
        {
            if let Some(qos) = self.qos.as_deref_mut() {
                qos.in_flight_packet_ids.clear();
            }
            let messages_to_resend: Vec<_> =
                session_state.in_flight_messages.values().cloned().collect();
            for inflight in messages_to_resend {
                let msg = &inflight.message;
                let qos = inflight.qos;
                if qos != QoS::AtMostOnce {
                    if let Some(new_packet_id) = self.get_next_packet_id() {
                        self.qos_mut()
                            .pending_acks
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

            self.will_message = Some(Box::new(WillInfo {
                topic: will_topic_str.clone(),
                message: will_props.message,
                qos: will_props.qos,
                retain: will_props.retain,
            }));
            debug!(
                "Last Will Testament configured for topic: {}",
                will_topic_str
            );
        }
        Ok(())
    }

    async fn handle_publish(
        &mut self,
        topic: Arc<str>,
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
            topic: Arc::clone(&topic),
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
                    .store_retained(Arc::clone(&message.topic), Arc::clone(&message))
                    .await;
            }
        }

        match qos {
            QoS::AtMostOnce => {
                self.router
                    .route_message(&self.state, &topic, message, self.message_tx.as_ref())
                    .await;
                Ok(())
            }
            QoS::AtLeastOnce => {
                self.router
                    .route_message(&self.state, &topic, message, self.message_tx.as_ref())
                    .await;
                if let Some(pid) = packet_id {
                    self.send_packet(Packet::PubAck { packet_id: pid }).await
                } else {
                    Ok(())
                }
            }
            QoS::ExactlyOnce => {
                if let Some(pid) = packet_id {
                    self.qos_mut()
                        .qos2_messages
                        .insert(pid, Arc::clone(&message));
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

            // A superseded session must not mutate shared subscription
            // state for a client ID a newer connection now owns. The
            // conditional add revalidates generation under the trie lock.
            let added = match self.generation {
                Some(generation) => self.state.add_subscription_if_current(
                    topic.clone(),
                    client_id.clone(),
                    generation,
                ),
                None => self
                    .state
                    .add_subscription(topic.clone(), client_id.clone()),
            };
            if self.generation.is_some_and(|generation| {
                !self
                    .state
                    .client_generation_is_current(&client_id, generation)
            }) {
                warn!(
                    "Rejecting SUBSCRIBE from superseded session for '{}'",
                    client_id
                );
                return_codes.put_u8(128);
                continue;
            }
            if added {
                self.subscription_count += 1;
            }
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
        self.write_buf.clear();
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
                topic: Arc::clone(&retained.topic),
                qos: retained.qos,
                retain: retained.retain,
                payload: retained.payload.clone(),
                packet_id,
            };

            let start_len = self.write_buf.len();
            packet.encode(&mut self.write_buf);

            if self.write_buf.len() > self.max_retained_buffer_size {
                self.write_buf.truncate(start_len);
                warn!(
                    "Retained messages buffer would exceed {} bytes, stopping early",
                    self.max_retained_buffer_size
                );
                break;
            }
        }

        if !self.write_buf.is_empty() {
            if let Err(e) = self
                .stream
                .as_mut()
                .expect("active session has a stream")
                .write_all(&self.write_buf)
                .await
            {
                warn!("Failed to send retained messages: {}", e);
            }
            self.write_buf.clear();
            self.shrink_write_buffer();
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
                // Superseded sessions must not remove the newer owner's
                // subscriptions (conditional removal revalidates under lock).
                let removed = match self.generation {
                    Some(generation) => self
                        .state
                        .remove_subscription_if_current(&topic, client_id, generation),
                    None => self.state.remove_subscription(&topic, client_id),
                };
                if removed {
                    self.subscription_count = self.subscription_count.saturating_sub(1);
                }
            }
        }

        self.send_packet(Packet::UnsubAck { packet_id }).await
    }

    async fn send_packet(&mut self, packet: Packet) -> Result<(), MqttError> {
        self.write_buf.clear();
        packet.encode(&mut self.write_buf);
        self.stream
            .as_mut()
            .expect("active session has a stream")
            .write_all(&self.write_buf)
            .await?;
        self.write_buf.clear();
        self.shrink_write_buffer();
        Ok(())
    }

    fn get_next_packet_id(&mut self) -> Option<u16> {
        let mut next = self.next_packet_id;
        let qos = self
            .qos
            .get_or_insert_with(|| Box::new(QosState::default()));
        for _ in 0..65535 {
            let id = next;
            next = next.wrapping_add(1);
            if next == 0 {
                next = 1;
            }

            if !qos.in_flight_packet_ids.contains(&id) {
                qos.in_flight_packet_ids.insert(id);
                self.next_packet_id = next;
                return Some(id);
            }
        }
        self.next_packet_id = next;

        error!(
            "All packet IDs are exhausted for client '{:?}'. Cannot send more messages.",
            self.client_id
        );
        None
    }

    async fn send_message_batch(
        &mut self,
        first: Arc<Message>,
        message_rx: &mut Option<mpsc::Receiver<Arc<Message>>>,
    ) -> Result<(), MqttError> {
        self.write_buf.clear();
        if let Err(e) = self.queue_message(first).await {
            self.flush_write_buf().await;
            return Err(e);
        }

        // Coalesce everything already waiting in the queue into a single
        // socket write. Under fan-out this turns N small `write` syscalls per
        // message into one, while still flushing promptly for slow producers.
        if let Some(rx) = message_rx {
            for _ in 1..MAX_BATCH_MESSAGES {
                if self.write_buf.len() >= MAX_BATCH_BYTES {
                    break;
                }
                match rx.try_recv() {
                    Ok(message) => {
                        if let Err(e) = self.queue_message(message).await {
                            // Flush the successfully encoded prefix before
                            // failing, rather than dropping those messages.
                            self.flush_write_buf().await;
                            return Err(e);
                        }
                    }
                    Err(_) => break,
                }
            }
        }

        self.stream
            .as_mut()
            .expect("active session has a stream")
            .write_all(&self.write_buf)
            .await?;
        self.write_buf.clear();
        self.shrink_write_buffer();
        Ok(())
    }

    /// Best-effort write of whatever is already encoded in `write_buf`
    /// (used when queueing a later batch message fails).
    async fn flush_write_buf(&mut self) {
        if self.write_buf.is_empty() {
            return;
        }
        if let Err(e) = self
            .stream
            .as_mut()
            .expect("active session has a stream")
            .write_all(&self.write_buf)
            .await
        {
            warn!("Failed to flush encoded prefix: {}", e);
        }
        self.write_buf.clear();
        self.shrink_write_buffer();
    }

    /// Encode one outgoing PUBLISH into `write_buf`, updating in-flight state
    /// and allocating a packet identifier when the QoS requires one.
    async fn queue_message(&mut self, message: Arc<Message>) -> Result<(), MqttError> {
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

        if let (Some(client_id), Some(pid)) = (&self.client_id, packet_id)
            && message.qos != QoS::AtMostOnce
            && !self.clean_session
        {
            self.state
                .add_in_flight_message(client_id, pid, message.clone(), message.qos);
            self.qos_mut()
                .pending_acks
                .insert(pid, (message.qos, Arc::clone(&message)));
        }

        let packet = Packet::Publish {
            topic: Arc::clone(&message.topic),
            qos: message.qos,
            retain: message.retain,
            payload: message.payload.clone(),
            packet_id,
        };
        packet.encode(&mut self.write_buf);
        Ok(())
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
                topic: Arc::from("test/topic"),
                payload: Bytes::from("test payload"),
                qos: QoS::ExactlyOnce,
                retain: false,
            });

            let packet_id = 1u16;
            session
                .qos_mut()
                .qos2_messages
                .insert(packet_id, Arc::clone(&message));
            session.client_id = Some(client_id.clone());
            session.clean_session = false;

            let pubrec = Packet::PubRec { packet_id };
            let _ = session.handle_packet(pubrec).await;

            let qos = session.qos.as_ref().expect("QoS state should exist");
            assert!(
                qos.pending_acks.contains_key(&packet_id),
                "QoS 2 message should be tracked in pending_acks after PUBREC"
            );

            let (_, tracked_message) = qos.pending_acks.get(&packet_id).unwrap();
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
                topic: Arc::from("test/topic"),
                payload: Bytes::from("test payload"),
                qos: QoS::ExactlyOnce,
                retain: false,
            });

            let packet_id = 1u16;
            session
                .qos_mut()
                .qos2_messages
                .insert(packet_id, Arc::clone(&message));
            session.client_id = Some(client_id);
            session.clean_session = true;

            let pubrec = Packet::PubRec { packet_id };
            let _ = session.handle_packet(pubrec).await;

            assert!(
                session
                    .qos
                    .as_ref()
                    .is_none_or(|qos| !qos.pending_acks.contains_key(&packet_id)),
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
        assert!(session.qos.is_none());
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
    #[tokio::test]
    async fn test_pipelined_packets_are_drained_without_growing_buffer() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let writer = tokio::spawn(async move {
            let mut stream = TcpStream::connect(addr).await.unwrap();
            let mut buf = BytesMut::new();
            for _ in 0..10_000u16 {
                Packet::Publish {
                    topic: Arc::from("test/topic"),
                    qos: QoS::AtMostOnce,
                    retain: false,
                    payload: bytes::Bytes::from_static(b"hello"),
                    packet_id: None,
                }
                .encode(&mut buf);
            }
            stream.write_all(&buf).await.unwrap();
        });

        let (stream, _) = listener.accept().await.unwrap();
        let mut session = Session::new(
            stream,
            BrokerState::new(),
            1024,
            10 * 1024 * 1024,
            1024 * 1024,
            100,
            5,
            AuthManager::new(),
            CancellationToken::new(),
        );

        for _ in 0..10_000 {
            let packet = session.read_packet().await.unwrap().unwrap();
            assert!(matches!(packet, Packet::Publish { .. }));
        }
        assert!(
            session.read_buf.capacity() <= READ_IO_BUFFER_TARGET * 2,
            "read buffer grew to {} bytes",
            session.read_buf.capacity()
        );
        writer.await.unwrap();
    }

    #[tokio::test]
    async fn test_large_packet_is_decoded_and_buffer_is_released() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let payload = vec![7u8; 100 * 1024];

        let writer = tokio::spawn(async move {
            let mut stream = TcpStream::connect(addr).await.unwrap();
            let mut buf = BytesMut::new();
            Packet::Publish {
                topic: Arc::from("test/large"),
                qos: QoS::AtMostOnce,
                retain: false,
                payload: bytes::Bytes::from(payload),
                packet_id: None,
            }
            .encode(&mut buf);
            stream.write_all(&buf).await.unwrap();
        });

        let (stream, _) = listener.accept().await.unwrap();
        let mut session = Session::new(
            stream,
            BrokerState::new(),
            1024,
            10 * 1024 * 1024,
            1024 * 1024,
            100,
            5,
            AuthManager::new(),
            CancellationToken::new(),
        );

        match session.read_packet().await.unwrap().unwrap() {
            Packet::Publish { payload, .. } => assert_eq!(payload.len(), 100 * 1024),
            other => panic!("unexpected packet: {other:?}"),
        }
        assert!(
            session.read_buf.capacity() < SHRINK_IO_BUFFER_THRESHOLD,
            "large read buffer was not released: {} bytes",
            session.read_buf.capacity()
        );
        writer.await.unwrap();
    }
    #[tokio::test]
    async fn test_park_and_resume_roundtrip() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let client = tokio::spawn(async move { TcpStream::connect(addr).await.unwrap() });
        let (stream, _) = listener.accept().await.unwrap();
        let _client = client.await.unwrap();

        let state = BrokerState::new();
        let mut session = Session::new(
            stream,
            state.clone(),
            1024,
            10 * 1024 * 1024,
            1024 * 1024,
            100,
            5,
            AuthManager::new(),
            CancellationToken::new(),
        );
        let client_id = "parked-client".to_string();
        session.client_id = Some(client_id.clone());
        session.clean_session = true;
        session.keep_alive = 30;
        session.keepalive_deadline =
            Some(tokio::time::Instant::now() + std::time::Duration::from_secs(45));
        let (tx, rx) = mpsc::channel(16);
        session.message_tx = Some(tx.clone());
        session.message_rx = Some(rx);
        session.generation = Some(state.claim_client_generation(&client_id));
        state.register_client(client_id.clone(), tx);

        let parked = Box::new(session).into_parked().await;
        assert_eq!(parked.client_id, client_id);
        assert!(state.get_client_sender(&client_id).is_none());

        let resumed = Session::resume(
            parked,
            state.clone(),
            1024,
            10 * 1024 * 1024,
            1024 * 1024,
            100,
            5,
            AuthManager::new(),
            CancellationToken::new(),
        )
        .await
        .expect("parked session still owns its client ID");
        assert_eq!(resumed.client_id.as_deref(), Some("parked-client"));
        assert!(resumed.clean_session);
        assert_eq!(resumed.keep_alive, 30);
        assert!(state.get_client_sender(&client_id).is_some());
    }

    #[tokio::test]
    async fn test_cleanup_of_superseded_session_keeps_newer_subscriptions() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let client = tokio::spawn(async move { TcpStream::connect(addr).await.unwrap() });
        let (stream, _) = listener.accept().await.unwrap();
        let _client = client.await.unwrap();

        let state = BrokerState::new();
        let client_id = "takeover-client".to_string();
        let mut session = Session::new(
            stream,
            state.clone(),
            1024,
            10 * 1024 * 1024,
            1024 * 1024,
            100,
            5,
            AuthManager::new(),
            CancellationToken::new(),
        );
        session.client_id = Some(client_id.clone());
        session.clean_session = true;

        // Old session registers, then a newer connection with the same ID
        // registers and subscribes.
        let (old_tx, _old_rx) = mpsc::channel(16);
        session.message_tx = Some(old_tx.clone());
        state.register_client(client_id.clone(), old_tx);
        let (new_tx, _new_rx) = mpsc::channel(16);
        state.register_client(client_id.clone(), new_tx);
        state.add_subscription("sensors/temp".to_string(), client_id.clone());
        assert_eq!(state.subscription_count(&client_id), 1);

        // The old clean session ends: it must not remove the newer
        // connection's subscriptions or registration.
        session.cleanup().await;

        assert_eq!(state.subscription_count(&client_id), 1);
        assert!(state.get_client_sender(&client_id).is_some());
        let subscriptions = state.subscriptions_read();
        assert_eq!(subscriptions.find_matching("sensors/temp").len(), 1);
    }
}
