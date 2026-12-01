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
use tracing::error;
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
/// per-connection mpsc channel. A single task polls sockets and creates a
/// session only when bytes are ready.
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

async fn parking_loop(config: ParkingConfig) {
    let mut parked: Vec<Parked> = Vec::new();
    let mut next: Vec<Parked> = Vec::new();

    let mut ticker = tokio::time::interval(Duration::from_millis(5));
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    loop {
        tokio::select! {
            _ = config.shutdown_token.cancelled() => {
                // Broker shutdown suppresses wills, matching active sessions.
                parked.clear();
                break;
            }
            _ = config.incoming.notified() => {
                let mut incoming = Vec::new();
                config.incoming.drain_into(&mut incoming);
                for item in incoming {
                    match item {
                        Incoming::Raw { stream } => {
                            let entry = Parked::Handshake {
                                stream,
                                read_buf: BytesMut::new(),
                                deadline: tokio::time::Instant::now()
                                    + Duration::from_secs(10),
                            };
                            if let Some(entry) = process_parked(entry, &config).await {
                                parked.push(entry);
                            }
                        }
                        Incoming::Idle(session) => parked.push(Parked::Idle(session)),
                    }
                }
            }
            _ = ticker.tick() => {
                next.clear();
                for entry in parked.drain(..) {
                    if let Some(entry) = process_parked(entry, &config).await {
                        next.push(entry);
                    }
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

async fn process_parked(entry: Parked, config: &ParkingConfig) -> Option<Parked> {
    let mut scratch = [0u8; 4096];
    match entry {
        Parked::Handshake {
            mut stream,
            mut read_buf,
            deadline,
        } => {
            if deadline <= tokio::time::Instant::now() {
                return None;
            }

            match read_available(&mut stream, &mut read_buf, &mut scratch) {
                Ok(0) => None,
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => Some(Parked::Handshake {
                    stream,
                    read_buf,
                    deadline,
                }),
                Err(_) => None,
                Ok(_) => match Packet::decode(&mut read_buf) {
                    Ok(Some(Packet::Connect {
                        client_id,
                        clean_session,
                        keep_alive,
                        username,
                        password,
                        will,
                    })) => {
                        handshake(
                            stream,
                            read_buf,
                            client_id,
                            clean_session,
                            keep_alive,
                            username,
                            password,
                            will,
                            config,
                        )
                        .await
                    }
                    Ok(Some(_)) => None,
                    Ok(None) => Some(Parked::Handshake {
                        stream,
                        read_buf,
                        deadline,
                    }),
                    Err(_) => None,
                },
            }
        }
        Parked::Idle(mut session) => {
            if session
                .keepalive_deadline
                .is_some_and(|deadline| deadline <= tokio::time::Instant::now())
            {
                expire(session, config.clone(), false);
                return None;
            }
            match read_available(&mut session.stream, &mut session.read_buf, &mut scratch) {
                Ok(0) => {
                    expire(session, config.clone(), false);
                    None
                }
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => Some(Parked::Idle(session)),
                Err(_) => {
                    expire(session, config.clone(), false);
                    None
                }
                Ok(_) => {
                    promote_idle(session, config.clone());
                    None
                }
            }
        }
    }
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
        let session = Session::resume(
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
        .await;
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
        let session = Session::resume(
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
        .await;
        session.cleanup_parked(false).await;
    });
}
