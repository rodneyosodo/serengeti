use crate::auth::AuthManager;
use crate::broker::session::{ParkedSession, RunOutcome, Session, will_from_packet};
use crate::broker::state::BrokerState;
use crate::protocol::packet::{Packet, validate_client_id};
use bytes::BytesMut;
use std::io::{self, Read, Write};
use std::net::TcpStream as StdTcpStream;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::net::TcpStream;
use tokio::sync::Notify;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;
use tracing::{debug, error};
use uuid::Uuid;

/// A connection handed to the parking task by the accept loop, or a session
/// that became idle and is being returned from a worker.
pub(crate) enum Incoming {
    Raw { stream: StdTcpStream },
    Idle(ParkedSession),
}

/// Shared queue between the accept loop / session workers and the parking
/// task. A plain mutexed vector avoids allocating a channel node for every
/// accepted connection.
pub(crate) struct IncomingQueue {
    queue: Mutex<Vec<Incoming>>,
    notify: Notify,
}

impl IncomingQueue {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            queue: Mutex::new(Vec::new()),
            notify: Notify::new(),
        })
    }

    pub fn push(&self, incoming: Incoming) {
        match self.queue.lock() {
            Ok(mut queue) => queue.push(incoming),
            Err(poisoned) => poisoned.into_inner().push(incoming),
        }
        self.notify.notify_one();
    }

    fn drain_into(&self, out: &mut Vec<Incoming>) {
        let mut queue = match self.queue.lock() {
            Ok(queue) => queue,
            Err(poisoned) => poisoned.into_inner(),
        };
        out.append(&mut queue);
    }

    async fn notified(&self) {
        self.notify.notified().await;
    }
}

/// Shared configuration for resuming parked connections. Cloning this is
/// cheap: broker state, auth and the cancellation token are reference counted.
#[derive(Clone)]
struct ParkingConfig {
    state: BrokerState,
    buffer_size: usize,
    max_read_buffer_size: usize,
    max_retained_buffer_size: usize,
    max_packet_errors: usize,
    message_send_timeout: usize,
    auth_manager: AuthManager,
    shutdown_token: CancellationToken,
    task_tracker: TaskTracker,
    incoming: Arc<IncomingQueue>,
}

enum Parked {
    /// A TCP connection that has not completed the MQTT CONNECT handshake.
    /// No session, queue, Tokio task or socket registration exists yet.
    Handshake {
        stream: StdTcpStream,
        read_buf: BytesMut,
        deadline: tokio::time::Instant,
    },
    /// A connected client with no subscriptions, no QoS state and no queued
    /// messages. No Tokio task or session allocation exists while parked.
    Idle(ParkedSession),
}

/// Holds idle connections without a Tokio task, a session allocation, or a
/// per-connection mpsc channel. A single task probes sockets with
/// nonblocking reads and dispatches handshake/promotion work to tracked
/// tasks, creating a session only when bytes are ready. Probing still costs
/// one `read` syscall per parked socket per sweep, but sweeps yield between
/// batches so they cannot starve the runtime.
pub(crate) struct ParkingLot {
    incoming: Arc<IncomingQueue>,
    handle: JoinHandle<()>,
}

impl ParkingLot {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        state: BrokerState,
        buffer_size: usize,
        max_read_buffer_size: usize,
        max_retained_buffer_size: usize,
        max_packet_errors: usize,
        message_send_timeout: usize,
        auth_manager: AuthManager,
        shutdown_token: CancellationToken,
        task_tracker: TaskTracker,
    ) -> Self {
        let incoming = IncomingQueue::new();
        let config = ParkingConfig {
            state,
            buffer_size,
            max_read_buffer_size,
            max_retained_buffer_size,
            max_packet_errors,
            message_send_timeout,
            auth_manager,
            shutdown_token,
            task_tracker,
            incoming: Arc::clone(&incoming),
        };
        Self {
            incoming,
            handle: tokio::spawn(parking_loop(config)),
        }
    }

    pub fn sender(&self) -> Arc<IncomingQueue> {
        Arc::clone(&self.incoming)
    }

    pub async fn wait(self) {
        let _ = self.handle.await;
    }
}

/// Number of parked entries probed before yielding to the runtime, so a
/// large sweep cannot starve incoming notifications or other tasks.
const PARK_BATCH: usize = 64;

async fn parking_loop(config: ParkingConfig) {
    let mut parked: Vec<Parked> = Vec::new();
    let mut next: Vec<Parked> = Vec::new();

    let mut ticker = tokio::time::interval(Duration::from_millis(5));
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    loop {
        tokio::select! {
            biased;
            _ = config.shutdown_token.cancelled() => {
                // Broker shutdown suppresses wills, matching active sessions.
                parked.clear();
                break;
            }
            _ = config.incoming.notified() => {
                let mut incoming = Vec::new();
                config.incoming.drain_into(&mut incoming);
                for (index, item) in incoming.into_iter().enumerate() {
                    if index > 0 && index % PARK_BATCH == 0 {
                        tokio::task::yield_now().await;
                    }
                    match item {
                        Incoming::Raw { stream } => {
                            let entry = Parked::Handshake {
                                stream,
                                read_buf: BytesMut::new(),
                                deadline: tokio::time::Instant::now()
                                    + Duration::from_secs(10),
                            };
                            dispatch_probe(probe_parked(entry, &config), &config, &mut parked);
                        }
                        Incoming::Idle(session) => parked.push(Parked::Idle(session)),
                    }
                }
            }
            _ = ticker.tick() => {
                next.clear();
                for (index, entry) in parked.drain(..).enumerate() {
                    if index > 0 && index % PARK_BATCH == 0 {
                        tokio::task::yield_now().await;
                    }
                    dispatch_probe(probe_parked(entry, &config), &config, &mut next);
                }
                std::mem::swap(&mut parked, &mut next);
            }
        }
    }
}

fn read_available(
    stream: &mut StdTcpStream,
    read_buf: &mut BytesMut,
    scratch: &mut [u8],
) -> io::Result<usize> {
    let n = stream.read(scratch)?;
    if n != 0 {
        read_buf.extend_from_slice(&scratch[..n]);
    }
    Ok(n)
}

/// A CONNECT packet decoded from a raw socket, ready for the async
/// handshake work (auth, session-state lookup, subscription cleanup).
struct ConnectReady {
    stream: StdTcpStream,
    read_buf: BytesMut,
    client_id: String,
    clean_session: bool,
    keep_alive: u16,
    username: Option<String>,
    password: Option<String>,
    will: Option<crate::protocol::packet::WillMessage>,
}

enum ProbeOutcome {
    Stay(Parked),
    Handshake(ConnectReady),
    PromoteIdle(ParkedSession),
    Expire(ParkedSession),
    Drop,
}

/// Probe one parked entry with a single nonblocking read. This never
/// awaits: slow work (CONNECT handshake, promotion, expiry cleanup) is
/// dispatched to tracked tasks by `dispatch_probe`, so one entry cannot
/// stall the sweep or incoming notifications.
fn probe_parked(entry: Parked, config: &ParkingConfig) -> ProbeOutcome {
    let mut scratch = [0u8; 4096];
    match entry {
        Parked::Handshake {
            mut stream,
            mut read_buf,
            deadline,
        } => {
            if deadline <= tokio::time::Instant::now() {
                return ProbeOutcome::Drop;
            }

            match read_available(&mut stream, &mut read_buf, &mut scratch) {
                Ok(0) => ProbeOutcome::Drop,
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                    ProbeOutcome::Stay(Parked::Handshake {
                        stream,
                        read_buf,
                        deadline,
                    })
                }
                Err(_) => ProbeOutcome::Drop,
                Ok(_) => match Packet::decode(&mut read_buf) {
                    Ok(Some(Packet::Connect {
                        client_id,
                        clean_session,
                        keep_alive,
                        username,
                        password,
                        will,
                    })) => ProbeOutcome::Handshake(ConnectReady {
                        stream,
                        read_buf,
                        client_id,
                        clean_session,
                        keep_alive,
                        username,
                        password,
                        will,
                    }),
                    Ok(Some(_)) => ProbeOutcome::Drop,
                    Ok(None) => ProbeOutcome::Stay(Parked::Handshake {
                        stream,
                        read_buf,
                        deadline,
                    }),
                    Err(_) => ProbeOutcome::Drop,
                },
            }
        }
        Parked::Idle(mut session) => {
            // A newer connection owns this client ID: drop the stale entry
            // without expiring or resuming it over the newer connection.
            if !config
                .state
                .client_generation_is_current(&session.client_id, session.generation)
            {
                return ProbeOutcome::Drop;
            }
            if session
                .keepalive_deadline
                .is_some_and(|deadline| deadline <= tokio::time::Instant::now())
            {
                return ProbeOutcome::Expire(session);
            }
            match read_available(&mut session.stream, &mut session.read_buf, &mut scratch) {
                Ok(0) => ProbeOutcome::Expire(session),
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                    ProbeOutcome::Stay(Parked::Idle(session))
                }
                Err(_) => ProbeOutcome::Expire(session),
                Ok(_) => ProbeOutcome::PromoteIdle(session),
            }
        }
    }
}

fn dispatch_probe(outcome: ProbeOutcome, config: &ParkingConfig, parked: &mut Vec<Parked>) {
    match outcome {
        ProbeOutcome::Stay(entry) => parked.push(entry),
        ProbeOutcome::Handshake(ready) => spawn_handshake(ready, config.clone()),
        ProbeOutcome::PromoteIdle(session) => promote_idle(session, config.clone()),
        ProbeOutcome::Expire(session) => expire(session, config.clone(), false),
        ProbeOutcome::Drop => {}
    }
}

/// Run the CONNECT handshake on a tracked task instead of awaiting it in
/// the parking sweep. On success the resulting idle session re-enters the
/// lot through the incoming queue; promotion paths spawn their own tasks.
fn spawn_handshake(ready: ConnectReady, config: ParkingConfig) {
    let task_tracker = config.task_tracker.clone();
    task_tracker.spawn(async move {
        let parked = handshake(
            ready.stream,
            ready.read_buf,
            ready.client_id,
            ready.clean_session,
            ready.keep_alive,
            ready.username,
            ready.password,
            ready.will,
            &config,
        )
        .await;
        if let Some(Parked::Idle(session)) = parked {
            config.incoming.push(Incoming::Idle(session));
        }
    });
}

#[allow(clippy::too_many_arguments)]
async fn handshake(
    mut stream: StdTcpStream,
    read_buf: BytesMut,
    client_id: String,
    clean_session: bool,
    keep_alive: u16,
    username: Option<String>,
    password: Option<String>,
    will: Option<crate::protocol::packet::WillMessage>,
    config: &ParkingConfig,
) -> Option<Parked> {
    if !validate_client_id(&client_id) && !clean_session {
        let _ = send_connack(&mut stream, 2);
        return None;
    }

    if config.auth_manager.is_enabled()
        && !config
            .auth_manager
            .authenticate(username.as_deref(), password.as_deref())
    {
        let _ = send_connack(&mut stream, 4);
        return None;
    }

    let client_id = if client_id.is_empty() {
        Uuid::now_v7().to_string()
    } else {
        client_id
    };

    // Claim ownership of this client ID: any parked entry for the same ID
    // now holds a stale generation and will be dropped on its next probe.
    let generation = config.state.claim_client_generation(&client_id);

    // A persistent session with in-flight messages needs the full CONNECT
    // path so it can resend them. Re-encode CONNECT and prepend any bytes the
    // client already pipelined after it.
    if !clean_session && config.state.get_session_state(&client_id).await.is_some() {
        let mut raw = BytesMut::with_capacity(read_buf.len() + 64);
        Packet::Connect {
            keep_alive,
            client_id,
            clean_session,
            username,
            password,
            will,
        }
        .encode(&mut raw);
        raw.extend_from_slice(&read_buf);
        promote_raw(stream, raw, config.clone());
        return None;
    }

    let will_message = match will_from_packet(will) {
        Ok(will) => will,
        Err(_) => return None,
    };

    let mut existing_subscriptions = config.state.subscription_count(&client_id);
    if clean_session && existing_subscriptions > 0 {
        config.state.remove_client_subscriptions(&client_id).await;
        existing_subscriptions = 0;
    }

    if send_connack(&mut stream, 0).is_err() {
        return None;
    }

    let now = tokio::time::Instant::now();
    let keepalive_deadline = if keep_alive > 0 {
        Some(now + Duration::from_secs_f64(keep_alive as f64 * 1.5))
    } else {
        None
    };

    let parked = ParkedSession {
        stream,
        client_id,
        generation,
        read_buf,
        keepalive_deadline,
        clean_session,
        keep_alive,
        will_message,
        username,
    };

    if !parked.read_buf.is_empty() || existing_subscriptions > 0 {
        // Parsed CONNECT and already pipelined more packets (for example
        // SUBSCRIBE), or a persistent session still owns subscriptions. Wake
        // a worker immediately.
        promote_idle(parked, config.clone());
        None
    } else {
        Some(Parked::Idle(parked))
    }
}

fn send_connack(stream: &mut StdTcpStream, return_code: u8) -> io::Result<()> {
    let packet = Packet::ConnAck {
        session_present: false,
        return_code,
    };
    let mut buffer = BytesMut::with_capacity(4);
    packet.encode(&mut buffer);
    stream.write_all(&buffer)
}

fn promote_idle(parked: ParkedSession, config: ParkingConfig) {
    config.task_tracker.spawn(async move {
        let Some(session) = Session::resume(
            parked,
            config.state.clone(),
            config.buffer_size,
            config.max_read_buffer_size,
            config.max_retained_buffer_size,
            config.max_packet_errors,
            config.message_send_timeout,
            config.auth_manager.clone(),
            config.shutdown_token.clone(),
        )
        .await
        else {
            // Stale generation: a newer connection owns this client ID.
            // Dropping the parked stream disconnects the old socket.
            debug!("Not resuming stale parked session");
            return;
        };
        match session.run().await {
            Ok(RunOutcome::Parked(parked)) => {
                config.incoming.push(Incoming::Idle(parked));
            }
            Ok(RunOutcome::Disconnected) => {}
            Err(e) => error!("Session error after waking parked connection: {}", e),
        }
    });
}

fn promote_raw(stream: StdTcpStream, read_buf: BytesMut, config: ParkingConfig) {
    config.task_tracker.spawn(async move {
        let _ = stream.set_nonblocking(true);
        let stream = match TcpStream::from_std(stream) {
            Ok(stream) => stream,
            Err(e) => {
                error!("Failed to resume persistent connection: {}", e);
                return;
            }
        };
        let session = Session::from_raw(
            stream,
            read_buf,
            config.state.clone(),
            config.buffer_size,
            config.max_read_buffer_size,
            config.max_retained_buffer_size,
            config.max_packet_errors,
            config.message_send_timeout,
            config.auth_manager.clone(),
            config.shutdown_token.clone(),
        );
        match session.run().await {
            Ok(RunOutcome::Parked(parked)) => {
                config.incoming.push(Incoming::Idle(parked));
            }
            Ok(RunOutcome::Disconnected) => {}
            Err(e) => error!("Session error after resuming persistent connection: {}", e),
        }
    });
}

fn expire(parked: ParkedSession, config: ParkingConfig, suppress_will: bool) {
    if suppress_will {
        return;
    }

    // A stale parked entry must not clean up (or publish the will of) a
    // client ID that a newer connection now owns.
    if !config
        .state
        .client_generation_is_current(&parked.client_id, parked.generation)
    {
        debug!(
            "Not expiring stale parked session for '{}'",
            parked.client_id
        );
        return;
    }

    // A clean session with no will has nothing to clean up: it was never
    // registered and owns no subscriptions or in-flight state. Dropping the
    // socket is enough, and avoids allocating a Session for every short-lived
    // connection (important for connection-rate workloads).
    if parked.will_message.is_none() {
        if !parked.clean_session {
            let state = config.state.clone();
            let client_id = parked.client_id;
            config.task_tracker.spawn(async move {
                state
                    .store_session_state(
                        client_id,
                        crate::broker::state::SessionState {
                            clean_session: false,
                            in_flight_messages: Default::default(),
                        },
                    )
                    .await;
            });
        }
        return;
    }

    config.task_tracker.spawn(async move {
        if let Some(session) = Session::resume(
            parked,
            config.state.clone(),
            config.buffer_size,
            config.max_read_buffer_size,
            config.max_retained_buffer_size,
            config.max_packet_errors,
            config.message_send_timeout,
            config.auth_manager.clone(),
            config.shutdown_token.clone(),
        )
        .await
        {
            session.cleanup_parked(false).await;
        }
    });
}
