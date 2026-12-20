use crate::auth::AuthManager;
use crate::broker::router::Router;
use crate::broker::state::{
    BrokerState, SERVER_RECEIVE_MAXIMUM, SERVER_TOPIC_ALIAS_MAXIMUM, SessionState,
    split_shared_filter,
};
use crate::error::MqttError;
use crate::protocol::packet::{
    Packet, SubscriptionRequest, validate_client_id, validate_topic_name,
};
use crate::protocol::properties::{
    ConnackProperties, ConnectProperties, DisconnectProperties, SubscribeProperties, WillProperties,
};
use crate::protocol::types::{
    ClientId, Message, ProtocolVersion, QoS, SubscriptionOptions, now_ms, reason_code,
};
use bytes::BytesMut;
use std::collections::{HashSet, VecDeque};
use std::net::TcpStream as StdTcpStream;
use std::sync::Arc;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
#[cfg(not(target_family = "wasm"))]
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
/// Cap on deliveries held behind a client's Receive Maximum.
/// Beyond this, excess QoS 1/2 deliveries are dropped (with a
/// warning) instead of growing broker memory without bound when a
/// subscriber never acknowledges.
const MAX_PENDING_OUTBOUND_MESSAGES: usize = 8192;

/// Transport a [`Session`] runs over. Native builds use
/// `tokio::net::TcpStream`; Wasm builds use the std-stream adapter in
/// `crate::wasm_stream` (Tokio has no `net` feature on Wasm). The
/// conversion pair bridges the parking lot, which always deals in
/// plain `std::net::TcpStream`s.
pub(crate) trait SessionStream: AsyncRead + AsyncWrite + Unpin + Send {
    fn from_std(stream: StdTcpStream) -> std::io::Result<Self>
    where
        Self: Sized;
    fn into_std(self) -> StdTcpStream;
}

#[cfg(not(target_family = "wasm"))]
impl SessionStream for TcpStream {
    fn from_std(stream: StdTcpStream) -> std::io::Result<Self> {
        TcpStream::from_std(stream)
    }

    fn into_std(self) -> StdTcpStream {
        self.into_std()
            .expect("nonblocking tokio stream can be converted")
    }
}

/// Default session transport for the host target.
#[cfg(not(target_family = "wasm"))]
pub(crate) type DefaultStream = TcpStream;
/// Default session transport on WebAssembly.
#[cfg(target_family = "wasm")]
pub(crate) type DefaultStream = crate::wasm_stream::WasiTcpStream;

/// State machine for one MQTT client connection.
///
/// Sessions are created internally by the broker for each accepted socket;
/// they handle the CONNECT handshake, packet processing, QoS state, keepalive,
/// will delivery and subscription bookkeeping.
pub struct Session<S = DefaultStream> {
    client_id: Option<ClientId>,
    state: BrokerState,
    router: Router,
    stream: Option<S>,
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
    /// Negotiated protocol version (`None` until CONNECT completes).
    protocol_version: Option<ProtocolVersion>,
    /// Effective Session Expiry Interval for this connection:
    /// MQTT 5.0 CONNECT value (default 0); MQTT 3.1.1 persistent
    /// sessions use u32::MAX (never expires), clean sessions 0.
    session_expiry_interval: u32,
    /// Session Expiry Interval override from a graceful MQTT 5.0
    /// DISCONNECT (already clamped to not exceed the CONNECT value).
    disconnect_session_expiry: Option<u32>,
    /// Client-advertised flow-control / limits (MQTT 5.0 CONNECT
    /// properties, with spec defaults when absent).
    receive_maximum: u16,
    maximum_packet_size: u32,
    topic_alias_maximum: u16,
    request_problem_information: bool,
    request_response_information: bool,
    /// Inbound Topic Aliases learned from this client (alias -> topic).
    inbound_topic_aliases: std::collections::HashMap<u16, Arc<str>>,
    /// Outbound Topic Aliases assigned for this client (topic -> alias).
    outbound_topic_aliases: std::collections::HashMap<Arc<str>, u16>,
    next_outbound_alias: u16,
    /// Deliveries held back by the client's Receive Maximum.
    pending_outbound: VecDeque<Arc<Message>>,
    /// Broker-wide connection sequence for this connection (see
    /// BrokerState::note_new_connection), for Will Delay checks.
    connection_seq: u64,
    graceful_disconnect: bool,
    message_send_timeout: usize,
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
    properties: WillProperties,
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
    // Negotiated MQTT 5.0 state that must survive parking (parking
    // is invisible to the client, aliases included).
    pub(crate) protocol_version: ProtocolVersion,
    pub(crate) session_expiry_interval: u32,
    pub(crate) receive_maximum: u16,
    pub(crate) maximum_packet_size: u32,
    pub(crate) topic_alias_maximum: u16,
    pub(crate) request_problem_information: bool,
    pub(crate) inbound_topic_aliases: std::collections::HashMap<u16, Arc<str>>,
    pub(crate) outbound_topic_aliases: std::collections::HashMap<Arc<str>, u16>,
    pub(crate) next_outbound_alias: u16,
    pub(crate) connection_seq: u64,
}

pub(crate) enum RunOutcome {
    Disconnected,
    Parked(Box<ParkedSession>),
}

/// Build the broker `Message` for a Will, carrying its Will
/// Properties as PUBLISH properties (3.1.3.2) and stamping the
/// receipt time at publication.
pub(crate) fn will_message_to_message(will: &WillInfo) -> Message {
    let mut properties = will.properties.to_publish_properties();
    properties.strip_delivery_fields();
    Message {
        topic: Arc::from(will.topic.as_str()),
        payload: will.message.clone(),
        qos: will.qos,
        retain: will.retain,
        properties,
        published_at_ms: now_ms(),
    }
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
        properties: will.properties,
    })))
}

#[allow(private_bounds)]
impl<S: SessionStream> Session<S> {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        stream: S,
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
            protocol_version: None,
            session_expiry_interval: 0,
            disconnect_session_expiry: None,
            receive_maximum: u16::MAX,
            maximum_packet_size: u32::MAX,
            topic_alias_maximum: 0,
            request_problem_information: true,
            request_response_information: false,
            inbound_topic_aliases: std::collections::HashMap::new(),
            outbound_topic_aliases: std::collections::HashMap::new(),
            next_outbound_alias: 1,
            pending_outbound: VecDeque::new(),
            connection_seq: 0,
            graceful_disconnect: false,
            message_send_timeout,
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
                    // MQTT 5.0: DISCONNECT 0x8D (Keep Alive timeout)
                    // before closing, where the client is v5.
                    self.send_disconnect_best_effort(reason_code::KEEP_ALIVE_TIMEOUT).await;
                    break;
                }
                _ = tokio::time::sleep_until(park_at), if self.can_park() => {
                    let parked = self.into_parked().await;
                    return Ok(RunOutcome::Parked(Box::new(parked)));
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
            && self.pending_outbound.is_empty()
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
        let stream = S::into_std(self.stream.take().expect("active session has a stream"));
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
            protocol_version: self.protocol_version.unwrap_or_default(),
            session_expiry_interval: self.session_expiry_interval,
            receive_maximum: self.receive_maximum,
            maximum_packet_size: self.maximum_packet_size,
            topic_alias_maximum: self.topic_alias_maximum,
            request_problem_information: self.request_problem_information,
            inbound_topic_aliases: std::mem::take(&mut self.inbound_topic_aliases),
            outbound_topic_aliases: std::mem::take(&mut self.outbound_topic_aliases),
            next_outbound_alias: self.next_outbound_alias,
            connection_seq: self.connection_seq,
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
        let stream = S::from_std(parked.stream).expect("parked stream is valid");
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
            protocol_version: Some(parked.protocol_version),
            session_expiry_interval: parked.session_expiry_interval,
            disconnect_session_expiry: None,
            receive_maximum: parked.receive_maximum,
            maximum_packet_size: parked.maximum_packet_size,
            topic_alias_maximum: parked.topic_alias_maximum,
            request_problem_information: parked.request_problem_information,
            request_response_information: false,
            inbound_topic_aliases: parked.inbound_topic_aliases,
            outbound_topic_aliases: parked.outbound_topic_aliases,
            next_outbound_alias: parked.next_outbound_alias,
            pending_outbound: VecDeque::new(),
            connection_seq: parked.connection_seq,
            graceful_disconnect: false,
            message_send_timeout,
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
        stream: S,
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

    /// Effective session expiry after applying any DISCONNECT
    /// override (already clamped at receipt).
    fn effective_session_expiry(&self) -> u32 {
        self.disconnect_session_expiry
            .unwrap_or(self.session_expiry_interval)
    }

    /// Whether the session state must survive this disconnect.
    /// MQTT 5.0 bases persistence solely on the effective Session
    /// Expiry Interval: Clean Start discards the *prior* session at
    /// connect time, but a session created with Clean Start=1 and a
    /// positive expiry still persists after disconnect. MQTT 3.1.1
    /// maps clean sessions to expiry 0 and persistent sessions to
    /// u32::MAX, so the same predicate covers both versions.
    fn session_persists(&self) -> bool {
        self.effective_session_expiry() > 0
    }

    async fn cleanup(&mut self) {
        if let Some(client_id) = &self.client_id {
            // Will handling: a graceful DISCONNECT (or broker
            // shutdown) already cleared `will_message`. A positive
            // Will Delay Interval defers publication to a tracked
            // task so a Clean Start=0 reconnect can cancel it.
            let will_delay = self
                .will_message
                .as_ref()
                .and_then(|w| w.properties.will_delay_interval)
                .unwrap_or(0);
            // Spec 3.1.3.2.2: the server delays the will until the
            // Will Delay Interval has passed *or the Session ends,
            // whichever happens first*. A finite Session Expiry
            // therefore caps the delay (expiry 0 = publish at once).
            let effective_will_delay = if self.session_expiry_interval == u32::MAX {
                will_delay
            } else {
                will_delay.min(self.session_expiry_interval)
            };
            if let Some(will) = &self.will_message {
                if matches!(self.protocol_version, Some(ProtocolVersion::Mqtt5)) && will_delay > 0 {
                    let will_box = self.will_message.take().expect("will checked above");
                    let client_id = client_id.clone();
                    let state = self.state.clone();
                    let router_timeout = self.message_send_timeout as u64;
                    let sequence = self.connection_seq;
                    tokio::spawn(async move {
                        tokio::time::sleep(std::time::Duration::from_secs(u64::from(
                            effective_will_delay,
                        )))
                        .await;
                        // Reconnected with Clean Start=0 inside the
                        // delay window: the will is cancelled.
                        if state.connection_clean_start_since(&client_id, sequence) == Some(false) {
                            debug!(
                                "Will for '{}' cancelled by Clean Start=0 reconnect during Will Delay",
                                client_id
                            );
                            return;
                        }
                        // A Will Message Expiry shorter than the
                        // delay means the will expires unpublished.
                        if let Some(expiry) = will_box.properties.message_expiry_interval
                            && effective_will_delay > expiry
                        {
                            debug!(
                                "Will for '{}' expired during Will Delay (expiry {}s < delay {}s)",
                                client_id, expiry, effective_will_delay
                            );
                            return;
                        }
                        let message = Arc::new(will_message_to_message(&will_box));
                        if will_box.retain {
                            state
                                .store_retained(Arc::clone(&message.topic), Arc::clone(&message))
                                .await;
                        }
                        let router = Router::new(router_timeout);
                        router
                            .route_message(&state, &will_box.topic, message, None, Some(&client_id))
                            .await;
                    });
                } else if let Err(e) = Box::pin(self.execute_will(will)).await {
                    error!(
                        "Failed to execute Last Will Testament for client '{}': {}",
                        client_id, e
                    );
                }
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
            let persists = self.session_persists();
            if !persists {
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
                self.state
                    .remove_session_state_if_current(client_id, self.generation);
            }

            if persists {
                let effective_expiry = self.effective_session_expiry();
                let session_state = SessionState {
                    clean_session: false,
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
                    queued_messages: self.pending_outbound.iter().cloned().collect(),
                    expires_at_ms: if effective_expiry == u32::MAX {
                        0
                    } else {
                        now_ms().saturating_add(u64::from(effective_expiry) * 1000)
                    },
                    session_expiry_interval: effective_expiry,
                };

                // Commit persistent state only if this session is still the
                // current generation owner at commit time (atomic check inside
                // `store_session_state_if_current`); a stale snapshot must not
                // overwrite a newer connection's in-flight state.
                self.state.store_session_state_if_current(
                    client_id.clone(),
                    self.generation,
                    session_state,
                );
            } else {
                // Drop any prior stored state (e.g. a session that
                // reconnected clean): it must not resurrect later.
                // Generation-conditional: a stale cleanup must not
                // delete its successor's in-flight state.
                self.state
                    .remove_session_state_if_current(client_id, self.generation);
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

        let message = Arc::new(will_message_to_message(will));

        if will.retain {
            self.state
                .store_retained(Arc::clone(&message.topic), Arc::clone(&message))
                .await;
        }

        self.router
            .route_message(
                &self.state,
                &will.topic,
                message,
                self.message_tx.as_ref(),
                self.client_id.as_deref(),
            )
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
                && remaining > self.server_maximum_packet_size()
            {
                error!(
                    "Frame remaining length {} exceeded {} bytes, clearing buffer",
                    remaining,
                    self.server_maximum_packet_size()
                );
                // MQTT 5.0: a packet beyond the advertised Maximum
                // Packet Size is answered with DISCONNECT 0x95
                // (Packet too large) before closing (4.13).
                if self.protocol_version.is_some_and(|v| v.is_v5()) {
                    self.send_disconnect_best_effort(reason_code::PACKET_TOO_LARGE)
                        .await;
                }
                self.read_buf.clear();
                self.incomplete_packet_attempts = 0;
                return Err(MqttError::MalformedPacket);
            }

            // Always drain a complete packet that is already buffered before
            // reading from the socket. The previous implementation read first,
            // so a fast publisher could keep appending data that had not been
            // decoded yet until the read buffer limit was hit.
            match Packet::decode_with_version(&mut self.read_buf, self.protocol_version) {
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
                    if matches!(e, MqttError::UnsupportedProtocolVersion(_)) {
                        // Answer with a v5-format CONNACK 0x84
                        // (Unsupported Protocol Version), then close.
                        let mut buf = BytesMut::with_capacity(8);
                        Packet::connack(
                            false,
                            reason_code::UNSUPPORTED_PROTOCOL_VERSION,
                            ProtocolVersion::Mqtt5,
                        )
                        .encode(&mut buf);
                        if let Some(stream) = self.stream.as_mut() {
                            let _ = stream.write_all(&buf).await;
                        }
                        self.read_buf.clear();
                        self.incomplete_packet_attempts = 0;
                        return Err(e);
                    }
                    // MQTT 5.0 post-CONNECT decode failures get a
                    // DISCONNECT carrying the mapped Reason Code
                    // (4.13.1) instead of an abrupt close.
                    if self.protocol_version.is_some_and(|v| v.is_v5())
                        && matches!(
                            e,
                            MqttError::MalformedPacket
                                | MqttError::ProtocolError
                                | MqttError::InvalidPacketType(_)
                                | MqttError::MalformedProperty(_)
                        )
                    {
                        let rc = if matches!(e, MqttError::ProtocolError) {
                            reason_code::PROTOCOL_ERROR
                        } else {
                            reason_code::MALFORMED_PACKET
                        };
                        self.send_disconnect_best_effort(rc).await;
                    }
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

    /// Maximum Packet Size this broker advertises (and enforces in
    /// both directions): the configured read-buffer ceiling.
    fn server_maximum_packet_size(&self) -> usize {
        self.max_read_buffer_size
    }

    /// Best-effort MQTT 5.0 DISCONNECT write (no-op for 3.1.1).
    /// Request Problem Information restricts Reason String / User
    /// Property on non-CONNACK/DISCONNECT packets only, so the
    /// reason code is always sent; no string is attached here.
    async fn send_disconnect_best_effort(&mut self, reason_code: u8) {
        if !self.protocol_version.is_some_and(|v| v.is_v5()) {
            return;
        }
        // Encode in a scope that ends before the await, so the Packet is
        // not kept in this future (and every caller's) across the write.
        {
            let packet = Packet::Disconnect {
                reason_code,
                properties: DisconnectProperties::default(),
                protocol_version: ProtocolVersion::Mqtt5,
            };
            self.write_buf.clear();
            packet.encode(&mut self.write_buf);
        }
        if let Some(stream) = self.stream.as_mut() {
            let _ = stream.write_all(&self.write_buf).await;
        }
        self.write_buf.clear();
    }

    /// Send a DISCONNECT with `reason_code` (MQTT 5.0), then fail
    /// the packet handler so the session closes (and any will is
    /// published, as for other ungraceful terminations).
    async fn protocol_error_disconnect(&mut self, reason_code: u8) -> Result<(), MqttError> {
        self.send_disconnect_best_effort(reason_code).await;
        Err(MqttError::ProtocolError)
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
                protocol_version,
                client_id,
                clean_start,
                keep_alive,
                username,
                password,
                will,
                properties,
            } => {
                Box::pin(self.handle_connect(
                    protocol_version,
                    client_id,
                    clean_start,
                    keep_alive,
                    username,
                    password,
                    will,
                    properties,
                ))
                .await
            }
            Packet::Publish {
                topic,
                qos,
                retain,
                properties,
                payload,
                packet_id,
                ..
            } => {
                self.handle_publish(topic, qos, retain, payload, packet_id, properties)
                    .await
            }
            Packet::Subscribe {
                packet_id,
                topics,
                properties,
                ..
            } => Box::pin(self.handle_subscribe(packet_id, topics, properties)).await,
            Packet::Unsubscribe {
                packet_id, topics, ..
            } => Box::pin(self.handle_unsubscribe(packet_id, topics)).await,
            Packet::PingReq => {
                debug!("PINGREQ");
                self.last_activity = tokio::time::Instant::now();
                self.update_keepalive_deadline();
                self.send_packet(Packet::PingResp).await
            }
            Packet::PubRel { packet_id, .. } => {
                debug!("PUBREL packet_id={}", packet_id);
                let known = self
                    .qos
                    .as_mut()
                    .and_then(|qos| qos.qos2_messages.remove(&packet_id));
                let (resp_reason, routed) = match &known {
                    Some(message) => {
                        self.router
                            .route_message(
                                &self.state,
                                &message.topic,
                                Arc::clone(message),
                                self.message_tx.as_ref(),
                                self.client_id.as_deref(),
                            )
                            .await;
                        (reason_code::SUCCESS, true)
                    }
                    None => (reason_code::PACKET_IDENTIFIER_NOT_FOUND, false),
                };
                let _ = routed;
                // MQTT 3.1.1 peers always see the short PUBCOMP form.
                let mut packet = Packet::pubcomp(packet_id);
                if self.protocol_version.is_some_and(|v| v.is_v5()) {
                    packet = Packet::PubComp {
                        packet_id,
                        reason_code: resp_reason,
                        properties: Default::default(),
                    };
                }
                self.send_packet(packet).await
            }
            Packet::PubAck {
                packet_id,
                reason_code,
                ..
            } => {
                debug!("PUBACK packet_id={} reason={}", packet_id, reason_code);
                if let Some(qos) = self.qos.as_deref_mut() {
                    qos.in_flight_packet_ids.remove(&packet_id);
                    qos.pending_acks.remove(&packet_id);
                }
                if let Some(client_id) = &self.client_id {
                    self.state.remove_in_flight_message(client_id, packet_id);
                }
                self.flush_pending_outbound().await
            }
            Packet::PubComp {
                packet_id,
                reason_code,
                ..
            } => {
                debug!("PUBCOMP packet_id={} reason={}", packet_id, reason_code);
                if let Some(qos) = self.qos.as_deref_mut() {
                    qos.in_flight_packet_ids.remove(&packet_id);
                    qos.pending_acks.remove(&packet_id);
                }
                if let Some(client_id) = &self.client_id {
                    self.state.remove_in_flight_message(client_id, packet_id);
                }
                self.flush_pending_outbound().await
            }
            Packet::PubRec {
                packet_id,
                reason_code,
                ..
            } => {
                debug!("PUBREC packet_id={} reason={}", packet_id, reason_code);
                // MQTT 5.0 Receive Maximum counting: a PUBREC with a
                // failure Reason Code (>= 0x80) frees the slot; a
                // successful PUBREC moves the QoS 2 delivery to its
                // PUBREL phase (slot held until PUBCOMP).
                let failed = reason_code >= 0x80;
                let pending = self
                    .qos
                    .as_ref()
                    .and_then(|qos| qos.pending_acks.get(&packet_id).cloned());
                if failed {
                    if let Some(qos) = self.qos.as_deref_mut() {
                        qos.in_flight_packet_ids.remove(&packet_id);
                        qos.pending_acks.remove(&packet_id);
                    }
                    if let Some(client_id) = &self.client_id {
                        self.state.remove_in_flight_message(client_id, packet_id);
                    }
                    self.flush_pending_outbound().await
                } else if pending.is_some() {
                    self.send_packet(Packet::pubrel(packet_id)).await
                } else {
                    // QoS 2 delivery with no tracked outbound message
                    // (e.g. tracked only in persistent state): still
                    // answer PUBREL so the handshake can complete.
                    self.send_packet(Packet::pubrel(packet_id)).await
                }
            }
            Packet::Disconnect {
                reason_code,
                properties,
                ..
            } => {
                debug!("DISCONNECT reason={}", reason_code);
                // MQTT 5.0: a Session Expiry Interval in DISCONNECT
                // may only shorten the CONNECT value; raising it
                // from zero invalidates the DISCONNECT (3.14.2.2.2).
                if self.protocol_version.is_some_and(|v| v.is_v5())
                    && let Some(requested) = properties.session_expiry_interval
                    && self.session_expiry_interval == 0
                    && requested > 0
                {
                    return self
                        .protocol_error_disconnect(reason_code::PROTOCOL_ERROR)
                        .await;
                }
                if let Some(requested) = properties.session_expiry_interval {
                    self.disconnect_session_expiry =
                        Some(requested.min(self.session_expiry_interval));
                }
                self.graceful_disconnect = true;
                self.will_message = None;
                Ok(())
            }
            Packet::Auth { reason_code, .. } => {
                debug!("AUTH reason={}", reason_code);
                // No enhanced-authentication exchange is in progress
                // (the broker supports none): Protocol Error.
                if self.protocol_version.is_some_and(|v| v.is_v5()) {
                    self.protocol_error_disconnect(reason_code::PROTOCOL_ERROR)
                        .await
                } else {
                    warn!("AUTH packet from non-v5 client");
                    Ok(())
                }
            }
            other => {
                // CONNACK/SUBACK/PUBLISH-acks in the wrong direction
                // and similar: MQTT 5.0 peers get DISCONNECT 0x82.
                warn!("Unhandled packet type: {:?}", other);
                if self.protocol_version.is_some_and(|v| v.is_v5()) {
                    return self
                        .protocol_error_disconnect(reason_code::PROTOCOL_ERROR)
                        .await;
                }
                Ok(())
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn handle_connect(
        &mut self,
        protocol_version: ProtocolVersion,
        client_id: String,
        clean_start: bool,
        keep_alive: u16,
        username: Option<String>,
        password: Option<String>,
        will: Option<crate::protocol::packet::WillMessage>,
        properties: ConnectProperties,
    ) -> Result<(), MqttError> {
        let is_v5 = protocol_version.is_v5();
        debug!(
            "CONNECT from client_id={}, clean_start={}, keep_alive={}, username={:?}, version={:?}",
            client_id, clean_start, keep_alive, username, protocol_version
        );

        // Client-ID validity is version-specific (3.1.3.1 / 3.1.2.x):
        // 3.1.1 requires 1-23 chars for persistent sessions; 5.0
        // allows up to 65,535 bytes and only rejects an empty ID
        // combined with Clean Start=0.
        if is_v5 {
            if client_id.is_empty() && !clean_start {
                self.send_packet(Packet::connack(
                    false,
                    if is_v5 {
                        reason_code::CLIENT_IDENTIFIER_NOT_VALID
                    } else {
                        2
                    },
                    protocol_version,
                ))
                .await?;
                return Err(MqttError::ProtocolError);
            }
            if properties.authentication_method.is_some() {
                // Enhanced authentication is not supported.
                self.send_packet(Packet::connack(
                    false,
                    reason_code::BAD_AUTHENTICATION_METHOD,
                    protocol_version,
                ))
                .await?;
                return Err(MqttError::NotAuthorized(
                    "Bad authentication method".to_string(),
                ));
            }
        } else if !validate_client_id(&client_id) && !clean_start {
            warn!("Invalid client ID: must be 1-23 characters or clean session must be set");
            self.send_packet(Packet::connack(
                false,
                if is_v5 {
                    reason_code::CLIENT_IDENTIFIER_NOT_VALID
                } else {
                    2
                },
                protocol_version,
            ))
            .await?;
            return Err(MqttError::MalformedPacket);
        }

        if !self.authenticate(&username, &password) {
            warn!(
                "Authentication failed for client '{}' with username '{:?}'",
                client_id, username
            );
            self.send_packet(Packet::connack(
                false,
                if is_v5 {
                    reason_code::BAD_USERNAME_OR_PASSWORD
                } else {
                    4
                },
                protocol_version,
            ))
            .await?;
            return Err(MqttError::NotAuthorized(
                "Invalid username or password".to_string(),
            ));
        }

        let supplied_empty_id = client_id.is_empty();
        let actual_client_id = if supplied_empty_id {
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

        // Prune an expired prior session before deciding Session
        // Present / resuming it.
        self.state.prune_expired_session(&actual_client_id);
        let prior_session = !clean_start
            && (self.state.get_session_state(&actual_client_id).is_some()
                || self.state.subscription_count(&actual_client_id) > 0);

        self.username = username;
        self.setup_will(will)?;
        self.clean_session = clean_start;
        self.protocol_version = Some(protocol_version);
        self.keep_alive = keep_alive;
        self.last_activity = tokio::time::Instant::now();
        self.update_keepalive_deadline();

        // Negotiated session/flow-control state.
        self.session_expiry_interval = if is_v5 {
            properties.session_expiry_interval.unwrap_or(0)
        } else if clean_start {
            0
        } else {
            u32::MAX
        };
        self.disconnect_session_expiry = None;
        self.receive_maximum = properties.receive_maximum.unwrap_or(u16::MAX);
        self.maximum_packet_size = properties.maximum_packet_size.unwrap_or(u32::MAX);
        self.topic_alias_maximum = properties.topic_alias_maximum.unwrap_or(0);
        self.request_problem_information = properties.request_problem_information.unwrap_or(true);
        self.request_response_information =
            properties.request_response_information.unwrap_or(false);
        self.connection_seq = self
            .state
            .note_new_connection(&actual_client_id, clean_start);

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

        if clean_start {
            self.state
                .remove_client_subscriptions_if_current(&actual_client_id, generation);
            self.state
                .remove_session_state_if_current(&actual_client_id, Some(generation));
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

        // CONNACK (with MQTT 5.0 negotiation properties) precedes any
        // redelivered application messages.
        let mut connack_properties = ConnackProperties::default();
        if is_v5 {
            if supplied_empty_id {
                connack_properties.assigned_client_identifier = Some(actual_client_id.clone());
            }
            connack_properties.receive_maximum = Some(SERVER_RECEIVE_MAXIMUM);
            connack_properties.retain_available = Some(1);
            connack_properties.maximum_packet_size = Some(self.server_maximum_packet_size() as u32);
            connack_properties.topic_alias_maximum = Some(SERVER_TOPIC_ALIAS_MAXIMUM);
            connack_properties.wildcard_subscription_available = Some(1);
            connack_properties.subscription_identifiers_available = Some(1);
            connack_properties.shared_subscription_available = Some(1);
            if self.request_response_information {
                // 3.2.2.3.15: Response Information MUST be sent when
                // the client requested it.
                connack_properties.response_information = Some("serengeti".to_string());
            }
        }
        self.send_packet(Packet::ConnAck {
            session_present: prior_session,
            reason_code: 0,
            protocol_version,
            properties: connack_properties,
        })
        .await?;

        if !clean_start {
            let session_state = self.state.take_session_state(&actual_client_id);
            if let Some(session_state) = session_state {
                if let Some(qos) = self.qos.as_deref_mut() {
                    qos.in_flight_packet_ids.clear();
                }
                let messages_to_resend: Vec<_> =
                    session_state.in_flight_messages.values().cloned().collect();
                for inflight in messages_to_resend {
                    let msg = &inflight.message;
                    let qos = inflight.qos;
                    if qos != QoS::AtMostOnce && !msg.is_expired_at(now_ms()) {
                        self.deliver_message_is_resend(msg, true).await?;
                    }
                }
                // Offline-queued QoS 1/2 messages, in publish order.
                for msg in &session_state.queued_messages {
                    if msg.is_expired_at(now_ms()) {
                        continue;
                    }
                    self.deliver_message_is_resend(msg, false).await?;
                }
            }
        }

        debug!(
            "Client '{}' connected successfully (username: {:?})",
            client_id, self.username
        );
        Ok(())
    }

    /// Encode and immediately flush one (re)delivered message during
    /// CONNECT processing (in-flight resend with DUP, or offline
    /// queue drain without).
    async fn deliver_message_is_resend(
        &mut self,
        message: &Message,
        dup: bool,
    ) -> Result<(), MqttError> {
        let mut cloned = (*message).clone();
        cloned.properties.message_expiry_interval = message.remaining_expiry_secs_at(now_ms());
        self.queue_message_inner(Arc::new(cloned), dup).await?;
        self.flush_write_buf().await;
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
                properties: will_props.properties,
            }));
            debug!(
                "Last Will Testament configured for topic: {}",
                will_topic_str
            );
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    async fn handle_publish(
        &mut self,
        topic: Arc<str>,
        qos: QoS,
        retain: bool,
        payload: bytes::Bytes,
        packet_id: Option<u16>,
        mut properties: crate::protocol::properties::PublishProperties,
    ) -> Result<(), MqttError> {
        let is_v5 = self.protocol_version.is_some_and(|v| v.is_v5());
        trace!(
            "PUBLISH to topic={}, qos={:?}, retain={}, payload_len={}",
            topic,
            qos,
            retain,
            payload.len()
        );

        // A PUBLISH sent from a Client to a Server MUST NOT contain
        // a Subscription Identifier [MQTT-3.3.4-6]: protocol error
        // (identifiers are only ever added by the server outbound).
        if is_v5 && !properties.subscription_identifiers.is_empty() {
            return self
                .protocol_error_disconnect(reason_code::PROTOCOL_ERROR)
                .await;
        }

        // Resolve a Topic Alias (3.3.2.3.4): an empty Topic Name with
        // an alias refers to the topic previously bound to it.
        let topic: Arc<str> = if is_v5 {
            match self.resolve_topic_alias(topic, properties.topic_alias) {
                Ok(resolved) => resolved,
                Err(rc) => {
                    return self.protocol_error_disconnect(rc).await;
                }
            }
        } else {
            topic
        };

        // MQTT 5.0 Payload Format Indicator=1 requires UTF-8 payload.
        if is_v5
            && properties.payload_format_indicator == Some(1)
            && std::str::from_utf8(&payload).is_err()
        {
            return self
                .reject_publish(packet_id, qos, reason_code::PAYLOAD_FORMAT_INVALID)
                .await;
        }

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
                if is_v5 {
                    return self
                        .reject_publish(packet_id, qos, reason_code::NOT_AUTHORIZED)
                        .await;
                }
                return Err(MqttError::NotAuthorized(format!(
                    "Not authorized to publish to '{}'",
                    topic
                )));
            }
        }

        // Receive Maximum (inbound): QoS 2 messages are held until
        // PUBREL, so their count is the meaningful inflight gauge.
        if is_v5
            && qos == QoS::ExactlyOnce
            && self
                .qos
                .as_ref()
                .is_some_and(|s| s.qos2_messages.len() as u16 >= SERVER_RECEIVE_MAXIMUM)
        {
            return self
                .protocol_error_disconnect(reason_code::RECEIVE_MAXIMUM_EXCEEDED)
                .await;
        }

        properties.strip_delivery_fields();
        let message = Arc::new(Message {
            topic: Arc::clone(&topic),
            payload: payload.clone(),
            qos,
            retain,
            properties,
            published_at_ms: now_ms(),
        });

        if retain {
            if payload.is_empty() {
                // Per MQTT spec: empty payload with retain flag deletes retained message
                self.state.delete_retained(&topic).await;
            } else if !message.is_expired_at(now_ms()) {
                self.state
                    .store_retained(Arc::clone(&message.topic), Arc::clone(&message))
                    .await;
            }
        }

        match qos {
            QoS::AtMostOnce => {
                self.router
                    .route_message(
                        &self.state,
                        &topic,
                        message,
                        self.message_tx.as_ref(),
                        self.client_id.as_deref(),
                    )
                    .await;
                Ok(())
            }
            QoS::AtLeastOnce => {
                self.router
                    .route_message(
                        &self.state,
                        &topic,
                        message,
                        self.message_tx.as_ref(),
                        self.client_id.as_deref(),
                    )
                    .await;
                if let Some(pid) = packet_id {
                    self.send_packet(Packet::puback(pid)).await
                } else {
                    Ok(())
                }
            }
            QoS::ExactlyOnce => {
                if let Some(pid) = packet_id {
                    self.qos_mut()
                        .qos2_messages
                        .insert(pid, Arc::clone(&message));
                    self.send_packet(Packet::pubrec(pid)).await
                } else {
                    Ok(())
                }
            }
        }
    }

    /// Resolve (and record) an inbound Topic Alias. Empty topic with
    /// an alias looks the binding up; a non-empty topic with an alias
    /// binds it. Errors carry the DISCONNECT reason (0x94).
    fn resolve_topic_alias(&mut self, topic: Arc<str>, alias: Option<u16>) -> Result<Arc<str>, u8> {
        let Some(alias) = alias else {
            return Ok(topic);
        };
        if alias == 0 || alias > SERVER_TOPIC_ALIAS_MAXIMUM {
            return Err(reason_code::TOPIC_ALIAS_INVALID);
        }
        if topic.is_empty() {
            self.inbound_topic_aliases
                .get(&alias)
                .cloned()
                .ok_or(reason_code::TOPIC_ALIAS_INVALID)
        } else {
            self.inbound_topic_aliases.insert(alias, Arc::clone(&topic));
            Ok(topic)
        }
    }

    /// Reject a QoS 1/2 PUBLISH without routing it: MQTT 5.0 gets the
    /// matching ack with the failure reason; QoS 0 drops silently.
    async fn reject_publish(
        &mut self,
        packet_id: Option<u16>,
        qos: QoS,
        reason: u8,
    ) -> Result<(), MqttError> {
        let Some(pid) = packet_id else {
            return Ok(());
        };
        match qos {
            QoS::AtLeastOnce => {
                self.send_packet(Packet::PubAck {
                    packet_id: pid,
                    reason_code: reason,
                    properties: Default::default(),
                })
                .await
            }
            QoS::ExactlyOnce => {
                self.send_packet(Packet::PubRec {
                    packet_id: pid,
                    reason_code: reason,
                    properties: Default::default(),
                })
                .await
            }
            QoS::AtMostOnce => Ok(()),
        }
    }

    async fn handle_subscribe(
        &mut self,
        packet_id: u16,
        topics: Vec<SubscriptionRequest>,
        properties: SubscribeProperties,
    ) -> Result<(), MqttError> {
        debug!("SUBSCRIBE packet_id={}, topics={:?}", packet_id, topics);
        let is_v5 = self.protocol_version.is_some_and(|v| v.is_v5());
        let failure_code: u8 = 0x80; // SUBACK failure for both versions (128 in 3.1.1)

        let client_id = match &self.client_id {
            Some(id) => id.clone(),
            None => return Ok(()),
        };

        let username = self.username.clone().unwrap_or_default();
        let mut reason_codes: Vec<u8> = Vec::with_capacity(topics.len());
        // (inner filter, options, is_new) for retained delivery after SUBACK.
        let mut retained_requests: Vec<(String, SubscriptionOptions, bool)> = Vec::new();

        for request in &topics {
            let raw_filter = &request.topic_filter;
            let mut options = request.options;
            if is_v5 {
                options.subscription_identifier = properties.subscription_identifier;
            }

            // Validate the (de-shared) filter.
            let (shared, inner_filter) = match split_shared_filter(raw_filter) {
                Some((_, inner)) => (true, inner),
                None if raw_filter.starts_with("$share/") => {
                    reason_codes.push(if is_v5 {
                        reason_code::TOPIC_FILTER_INVALID
                    } else {
                        failure_code
                    });
                    continue;
                }
                None => (false, raw_filter.clone()),
            };
            if crate::protocol::packet::validate_topic_filter(&inner_filter).is_err() {
                reason_codes.push(if is_v5 {
                    reason_code::TOPIC_FILTER_INVALID
                } else {
                    failure_code
                });
                continue;
            }
            let _ = shared;

            if self.auth_manager.is_enabled()
                && !self.auth_manager.can_subscribe(&username, &inner_filter)
            {
                warn!(
                    "Unauthorized subscribe attempt by user '{}' to topic '{}'",
                    username, raw_filter
                );
                reason_codes.push(if is_v5 {
                    reason_code::NOT_AUTHORIZED
                } else {
                    failure_code
                });
                continue;
            }

            // A superseded session must not mutate shared subscription
            // state for a client ID a newer connection now owns. The
            // conditional add revalidates generation under the trie lock.
            let added = match self.generation {
                Some(generation) => self.state.add_subscription_with_options_if_current(
                    raw_filter.clone(),
                    client_id.clone(),
                    options,
                    generation,
                ),
                None => self.state.add_subscription_with_options(
                    raw_filter.clone(),
                    client_id.clone(),
                    options,
                ),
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
                reason_codes.push(if is_v5 {
                    reason_code::NOT_AUTHORIZED
                } else {
                    failure_code
                });
                continue;
            }

            retained_requests.push((inner_filter, options, added));
            reason_codes.push(options.qos as u8);
        }
        self.subscription_count = self.state.subscription_count(&client_id);

        // SUBACK precedes retained deliveries [MQTT-3.8.4-1].
        self.send_packet(Packet::SubAck {
            packet_id,
            reason_codes,
            properties: Default::default(),
            protocol_version: self.protocol_version.unwrap_or_default(),
        })
        .await?;

        // Retained messages per Retain Handling (3.8.3.1): 0 = always,
        // 1 = only for a newly-established subscription, 2 = never.
        let mut sent_topics: HashSet<Arc<str>> = HashSet::new();
        for (inner_filter, options, is_new) in &retained_requests {
            let send = match options.retain_handling {
                crate::protocol::types::RetainHandling::SendAtSubscribe => true,
                crate::protocol::types::RetainHandling::SendIfNewSubscription => *is_new,
                crate::protocol::types::RetainHandling::NeverSend => false,
            };
            if send {
                self.send_retained_messages_matching(inner_filter, *options, &mut sent_topics)
                    .await;
            }
        }

        Ok(())
    }

    async fn send_retained_messages_matching(
        &mut self,
        filter: &str,
        granted: SubscriptionOptions,
        sent_topics: &mut HashSet<Arc<str>>,
    ) {
        let retained_messages = self.state.get_matching_retained(filter).await;
        let is_v5 = self.protocol_version.is_some_and(|v| v.is_v5());
        self.write_buf.clear();
        for retained in retained_messages {
            if !sent_topics.insert(Arc::clone(&retained.topic)) {
                continue;
            }
            if retained.is_expired_at(now_ms()) {
                // Skip without deleting: this snapshot may be stale —
                // a publisher may already have stored a newer retained
                // message for the same topic after our read, and an
                // unconditional delete would remove that newer message.
                continue;
            }
            let effective_qos = retained.qos.min(granted.qos);
            let mut adjusted = (*retained).clone();
            adjusted.qos = effective_qos;
            adjusted.retain = true;
            adjusted.properties.strip_delivery_fields();
            if let Some(sub_id) = granted.subscription_identifier {
                adjusted.properties.subscription_identifiers = vec![sub_id];
            }
            adjusted.properties.message_expiry_interval =
                retained.remaining_expiry_secs_at(now_ms());
            let adjusted = Arc::new(adjusted);

            // Respect the client's Receive Maximum: hold the excess
            // for flush on the next ack instead of sending now.
            if is_v5
                && effective_qos != QoS::AtMostOnce
                && self.inflight_count() as u16 >= self.receive_maximum
            {
                if self.pending_outbound.len() >= MAX_PENDING_OUTBOUND_MESSAGES {
                    warn!(
                        "Pending outbound backlog full for client '{:?}'; dropping retained delivery to '{}'",
                        self.client_id, adjusted.topic
                    );
                    continue;
                }
                self.pending_outbound.push_back(adjusted);
                continue;
            }

            let packet_id = if effective_qos != QoS::AtMostOnce {
                self.get_next_packet_id()
            } else {
                None
            };
            if effective_qos != QoS::AtMostOnce && packet_id.is_none() {
                warn!(
                    "Cannot send retained message: packet IDs exhausted for client '{:?}'",
                    self.client_id
                );
                continue;
            }
            if let Some(pid) = packet_id {
                self.qos_mut()
                    .pending_acks
                    .insert(pid, (effective_qos, Arc::clone(&adjusted)));
                if !self.clean_session
                    && let Some(client_id) = &self.client_id
                {
                    self.state.add_in_flight_message(
                        client_id,
                        pid,
                        Arc::clone(&adjusted),
                        effective_qos,
                    );
                }
            }

            let mut properties = adjusted.properties.clone();
            let alias_bound = self.apply_outbound_alias(&adjusted.topic, &mut properties);
            let wire_topic = if alias_bound {
                Arc::from("")
            } else {
                Arc::clone(&adjusted.topic)
            };
            let packet = Packet::Publish {
                topic: wire_topic,
                qos: effective_qos,
                retain: true,
                dup: false,
                payload: adjusted.payload.clone(),
                packet_id,
                properties,
                protocol_version: self.protocol_version.unwrap_or_default(),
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
            if is_v5 && self.write_buf.len() - start_len > self.maximum_packet_size as usize {
                self.write_buf.truncate(start_len);
                warn!(
                    "Retained message for '{}' exceeds client Maximum Packet Size, skipping",
                    adjusted.topic
                );
                continue;
            }
        }

        // Messages held by Receive Maximum are already queued; flush
        // the batch accumulated above.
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
        let is_v5 = self.protocol_version.is_some_and(|v| v.is_v5());
        let mut reason_codes: Vec<u8> = Vec::with_capacity(topics.len());

        if let Some(client_id) = &self.client_id {
            for topic in &topics {
                // Superseded sessions must not remove the newer owner's
                // subscriptions (conditional removal revalidates under lock).
                let removed = match self.generation {
                    Some(generation) => self
                        .state
                        .remove_subscription_if_current(topic, client_id, generation),
                    None => self.state.remove_subscription(topic, client_id),
                };
                reason_codes.push(if removed {
                    reason_code::SUCCESS
                } else if is_v5 {
                    reason_code::NO_SUBSCRIPTION_EXISTED
                } else {
                    reason_code::SUCCESS
                });
            }
            self.subscription_count = self.state.subscription_count(client_id);
        }

        self.send_packet(Packet::UnsubAck {
            packet_id,
            reason_codes,
            properties: Default::default(),
            protocol_version: self.protocol_version.unwrap_or_default(),
        })
        .await
    }

    /// Encode `packet` now and return the write. Deliberately not an
    /// `async fn`: the 392-byte `Packet` is consumed before the returned
    /// future exists, so it is not stored across the await in every
    /// caller's state machine (the session task's size is its largest
    /// state, paid per connection).
    fn send_packet(
        &mut self,
        packet: Packet,
    ) -> impl std::future::Future<Output = Result<(), MqttError>> + '_ {
        self.write_buf.clear();
        packet.encode(&mut self.write_buf);
        drop(packet);
        self.write_encoded()
    }

    /// Write `write_buf` (already encoded) to the socket.
    async fn write_encoded(&mut self) -> Result<(), MqttError> {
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
            if matches!(e, MqttError::PacketTooLarge) {
                self.send_disconnect_best_effort(reason_code::PACKET_TOO_LARGE)
                    .await;
            }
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
                            if matches!(e, MqttError::PacketTooLarge) {
                                self.send_disconnect_best_effort(reason_code::PACKET_TOO_LARGE)
                                    .await;
                            }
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

    /// Number of QoS 1/2 PUBLISH packets sent to this client and
    /// not yet acknowledged (the Receive Maximum gauge).
    fn inflight_count(&self) -> usize {
        self.qos
            .as_ref()
            .map(|qos| qos.in_flight_packet_ids.len())
            .unwrap_or(0)
    }

    /// Assign (or reuse) an outbound Topic Alias for `topic` when the
    /// client advertised a non-zero Topic Alias Maximum. Mutates the
    /// delivery properties; encoding then emits an empty Topic Name.
    /// Returns `true` when the alias binding for this topic was
    /// already established (sent to the client earlier), meaning
    /// the Topic Name may be omitted. On first assignment the
    /// caller must send the full Topic Name together with the
    /// alias so the client can resolve later aliased deliveries
    /// (3.3.2.3.4).
    fn apply_outbound_alias(
        &mut self,
        topic: &Arc<str>,
        properties: &mut crate::protocol::properties::PublishProperties,
    ) -> bool {
        if !self.protocol_version.is_some_and(|v| v.is_v5()) || self.topic_alias_maximum == 0 {
            return false;
        }
        if let Some(alias) = self.outbound_topic_aliases.get(topic) {
            properties.topic_alias = Some(*alias);
            return true;
        }
        if (self.outbound_topic_aliases.len() as u16) >= self.topic_alias_maximum {
            return false;
        }
        // Allocate the next free alias in 1..=topic_alias_maximum.
        let mut candidate = self.next_outbound_alias;
        for _ in 0..self.topic_alias_maximum {
            if candidate == 0 {
                candidate = 1;
            }
            if !self
                .outbound_topic_aliases
                .values()
                .any(|a| *a == candidate)
            {
                break;
            }
            candidate = if candidate >= self.topic_alias_maximum {
                1
            } else {
                candidate + 1
            };
        }
        self.next_outbound_alias = if candidate >= self.topic_alias_maximum {
            1
        } else {
            candidate + 1
        };
        self.outbound_topic_aliases
            .insert(Arc::clone(topic), candidate);
        properties.topic_alias = Some(candidate);
        false
    }

    /// Send deliveries held back by the client's Receive Maximum,
    /// now that acknowledgements freed slots.
    async fn flush_pending_outbound(&mut self) -> Result<(), MqttError> {
        if self.pending_outbound.is_empty() {
            return Ok(());
        }
        self.write_buf.clear();
        while let Some(message) = self.pending_outbound.front() {
            if message.qos != QoS::AtMostOnce
                && self.inflight_count() as u16 >= self.receive_maximum
            {
                break;
            }
            let message = self.pending_outbound.pop_front().expect("checked above");
            // A held message may have passed its Message Expiry
            // while awaiting acknowledgements: drop it instead of
            // delivering stale data, and rewrite the remaining
            // validity for messages still valid.
            if message.is_expired_at(now_ms()) {
                trace!(
                    "Dropping expired held message for topic '{}'",
                    message.topic
                );
                continue;
            }
            let mut message = (*message).clone();
            message.properties.message_expiry_interval = message.remaining_expiry_secs_at(now_ms());
            if let Err(e) = self.queue_message_inner(Arc::new(message), false).await {
                self.flush_write_buf().await;
                return Err(e);
            }
            if self.write_buf.len() >= MAX_BATCH_BYTES {
                break;
            }
        }
        if !self.write_buf.is_empty() {
            self.stream
                .as_mut()
                .expect("active session has a stream")
                .write_all(&self.write_buf)
                .await?;
            self.write_buf.clear();
            self.shrink_write_buffer();
        }
        Ok(())
    }

    /// Encode one outgoing PUBLISH into `write_buf`, updating in-flight
    /// state and allocating a packet identifier when the QoS requires
    /// one. For MQTT 5.0 the client's Receive Maximum is honoured
    /// (excess deliveries queue in `pending_outbound`) and the
    /// client's Maximum Packet Size is enforced (PacketTooLarge).
    async fn queue_message(&mut self, message: Arc<Message>) -> Result<(), MqttError> {
        self.queue_message_inner(message, false).await
    }

    async fn queue_message_inner(
        &mut self,
        message: Arc<Message>,
        dup: bool,
    ) -> Result<(), MqttError> {
        let is_v5 = self.protocol_version.is_some_and(|v| v.is_v5());
        if is_v5
            && message.qos != QoS::AtMostOnce
            && self.inflight_count() as u16 >= self.receive_maximum
        {
            if self.pending_outbound.len() >= MAX_PENDING_OUTBOUND_MESSAGES {
                warn!(
                    "Pending outbound backlog full for client '{:?}'; dropping QoS {:?} delivery to '{}'",
                    self.client_id, message.qos, message.topic
                );
                return Ok(());
            }
            self.pending_outbound.push_back(message);
            return Ok(());
        }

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

        if let Some(pid) = packet_id {
            // Tracked for PUBREC/PUBACK handling in-session, and in
            // persistent session state when the session survives.
            self.qos_mut()
                .pending_acks
                .insert(pid, (message.qos, Arc::clone(&message)));
            if !self.clean_session
                && let Some(client_id) = &self.client_id
            {
                self.state
                    .add_in_flight_message(client_id, pid, Arc::clone(&message), message.qos);
            }
        }

        let mut properties = message.properties.clone();
        let alias_bound = self.apply_outbound_alias(&message.topic, &mut properties);
        let wire_topic = if alias_bound {
            Arc::from("")
        } else {
            Arc::clone(&message.topic)
        };

        let packet = Packet::Publish {
            topic: wire_topic,
            qos: message.qos,
            retain: message.retain,
            dup,
            payload: message.payload.clone(),
            packet_id,
            properties,
            protocol_version: self.protocol_version.unwrap_or_default(),
        };
        let start_len = self.write_buf.len();
        packet.encode(&mut self.write_buf);
        if is_v5 && self.write_buf.len() - start_len > self.maximum_packet_size as usize {
            self.write_buf.truncate(start_len);
            return Err(MqttError::PacketTooLarge);
        }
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
                properties: Default::default(),
                published_at_ms: 0,
            });

            let packet_id = 1u16;
            session
                .qos_mut()
                .pending_acks
                .insert(packet_id, (QoS::ExactlyOnce, Arc::clone(&message)));
            session.client_id = Some(client_id.clone());
            session.clean_session = false;

            let pubrec = Packet::pubrec(packet_id);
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
    async fn test_qos2_message_tracked_in_memory_with_clean_session() {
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
                properties: Default::default(),
                published_at_ms: 0,
            });

            let packet_id = 1u16;
            session
                .qos_mut()
                .pending_acks
                .insert(packet_id, (QoS::ExactlyOnce, Arc::clone(&message)));
            session.client_id = Some(client_id);
            session.clean_session = true;

            let pubrec = Packet::pubrec(packet_id);
            let _ = session.handle_packet(pubrec).await;

            // In-memory phase tracking exists for clean sessions too
            // (it drives the PUBREL half of the handshake); only the
            // persistent redelivery store is skipped for clean sessions.
            assert!(
                session
                    .qos
                    .as_ref()
                    .is_some_and(|qos| qos.pending_acks.contains_key(&packet_id)),
                "QoS 2 message should stay in pending_acks after PUBREC (awaiting PUBCOMP)"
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
                Packet::publish(
                    Arc::from("test/topic"),
                    QoS::AtMostOnce,
                    false,
                    bytes::Bytes::from_static(b"hello"),
                    None,
                )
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
            Packet::publish(
                Arc::from("test/large"),
                QoS::AtMostOnce,
                false,
                bytes::Bytes::from(payload),
                None,
            )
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

        let resumed = Session::<TcpStream>::resume(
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
    async fn test_pending_outbound_backlog_is_bounded() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let stream = std::net::TcpStream::connect(addr).unwrap();
        stream.set_nonblocking(true).unwrap();
        let stream = TcpStream::from_std(stream).unwrap();
        let _client = std::net::TcpStream::connect(addr).unwrap();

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
        session.protocol_version = Some(ProtocolVersion::Mqtt5);
        session.receive_maximum = 1;
        session.qos_mut().in_flight_packet_ids.insert(1);
        let filler = || {
            Arc::new(Message::new(
                Arc::from("flood/topic"),
                Bytes::from_static(b"x"),
                QoS::AtLeastOnce,
                false,
            ))
        };
        for _ in 0..MAX_PENDING_OUTBOUND_MESSAGES {
            session.pending_outbound.push_back(filler());
        }
        // At the cap, further held deliveries are dropped, not queued.
        session.queue_message(filler()).await.unwrap();
        assert_eq!(
            session.pending_outbound.len(),
            MAX_PENDING_OUTBOUND_MESSAGES
        );
    }

    #[tokio::test]
    async fn test_flush_pending_outbound_drops_expired() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let stream = std::net::TcpStream::connect(addr).unwrap();
        stream.set_nonblocking(true).unwrap();
        let stream = TcpStream::from_std(stream).unwrap();
        let _client = std::net::TcpStream::connect(addr).unwrap();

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
        session.protocol_version = Some(ProtocolVersion::Mqtt5);
        session.receive_maximum = u16::MAX;
        let mut expired = Message::new(
            Arc::from("stale/topic"),
            Bytes::from_static(b"stale"),
            QoS::AtLeastOnce,
            false,
        );
        expired.properties.message_expiry_interval = Some(1);
        expired.published_at_ms = now_ms() - 10_000;
        session.pending_outbound.push_back(Arc::new(expired));

        session.flush_pending_outbound().await.unwrap();
        assert!(
            session.pending_outbound.is_empty(),
            "expired held message must be dropped on flush, not delivered"
        );
    }

    #[tokio::test]
    async fn test_cleanup_of_stale_session_preserves_successor_session_state() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let client = tokio::spawn(async move { TcpStream::connect(addr).await.unwrap() });
        let (stream, _) = listener.accept().await.unwrap();
        let _client = client.await.unwrap();

        let state = BrokerState::new();
        let client_id = "takeover-state".to_string();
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
        let gen1 = state.claim_client_generation(&client_id);
        session.generation = Some(gen1);
        session.client_id = Some(client_id.clone());
        session.clean_session = true;
        let (old_tx, _old_rx) = mpsc::channel(16);
        session.message_tx = Some(old_tx.clone());
        state.register_client(client_id.clone(), old_tx);

        // Successor takes over the ID and stores in-flight state.
        let gen2 = state.claim_client_generation(&client_id);
        let (new_tx, _new_rx) = mpsc::channel(16);
        state.register_client(client_id.clone(), new_tx);
        assert!(state.store_session_state_if_current(
            client_id.clone(),
            Some(gen2),
            SessionState {
                clean_session: false,
                ..Default::default()
            },
        ));

        session.cleanup().await;
        assert!(
            state.get_session_state(&client_id).is_some(),
            "stale cleanup must not delete successor's session state"
        );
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
