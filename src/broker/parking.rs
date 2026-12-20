//! Idle-connection parking loop.
//!
//! Connections without subscriptions or QoS state are parked in a shared
//! kernel `poll` loop instead of occupying a Tokio task and session
//! allocation. The internal `ParkingLot` is used by [`crate::broker::Broker`].

use crate::auth::AuthManager;
#[cfg(target_family = "wasm")]
use crate::broker::session::SessionStream;
use crate::broker::session::{DefaultStream, ParkedSession, RunOutcome, Session, will_from_packet};
use crate::broker::state::{BrokerState, SERVER_RECEIVE_MAXIMUM, SERVER_TOPIC_ALIAS_MAXIMUM};
use crate::error::MqttError;
use crate::protocol::packet::{Packet, validate_client_id};
use crate::protocol::properties::{ConnackProperties, ConnectProperties};
use crate::protocol::types::{ProtocolVersion, now_ms, reason_code};
use bytes::BytesMut;
use std::collections::VecDeque;
use std::io::{self, Read, Write};
use std::net::TcpStream as StdTcpStream;
#[cfg(any(unix, target_family = "wasm"))]
use std::os::fd::AsRawFd;
#[cfg(unix)]
use std::os::unix::net::UnixStream;
use std::sync::{Arc, Mutex};
use std::time::Duration;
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
    Idle(Box<ParkedSession>),
}

/// Shared queue between the accept loop / session workers and the parking
/// task. A plain mutexed vector avoids allocating a channel node for every
/// accepted connection.
pub(crate) struct IncomingQueue {
    queue: Mutex<Vec<Incoming>>,
    notify: Notify,
    /// Write end of a socketpair the parking task includes in its `poll`
    /// set, so a push wakes `poll` immediately instead of waiting for the
    /// poll timeout. (Unix only; other platforms wake via `notify` plus a
    /// bounded poll timeout.)
    #[cfg(unix)]
    wake_writer: Mutex<UnixStream>,
    #[cfg(unix)]
    wake_reader: Mutex<UnixStream>,
}

impl IncomingQueue {
    fn new() -> Arc<Self> {
        #[cfg(unix)]
        let (wake_writer, wake_reader) = {
            let (writer, reader) = UnixStream::pair().expect("socketpair for parking wakeup");
            writer
                .set_nonblocking(true)
                .expect("nonblocking wake writer");
            reader
                .set_nonblocking(true)
                .expect("nonblocking wake reader");
            (Mutex::new(writer), Mutex::new(reader))
        };
        Arc::new(Self {
            queue: Mutex::new(Vec::new()),
            notify: Notify::new(),
            #[cfg(unix)]
            wake_writer,
            #[cfg(unix)]
            wake_reader,
        })
    }

    pub fn push(&self, incoming: Incoming) {
        match self.queue.lock() {
            Ok(mut queue) => queue.push(incoming),
            Err(poisoned) => poisoned.into_inner().push(incoming),
        }
        self.wake();
    }

    /// Wake the parking task out of its `poll`/sleep without queueing work.
    fn wake(&self) {
        #[cfg(unix)]
        {
            // A full wake pipe already holds a pending wakeup; ignore errors.
            let mut writer = match self.wake_writer.lock() {
                Ok(writer) => writer,
                Err(poisoned) => poisoned.into_inner(),
            };
            let _ = writer.write_all(&[1u8]);
        }
        self.notify.notify_one();
    }

    #[cfg(unix)]
    fn wake_reader_fd(&self) -> i32 {
        self.wake_reader
            .lock()
            .map(|reader| reader.as_raw_fd())
            .unwrap_or_else(|poisoned| poisoned.into_inner().as_raw_fd())
    }

    /// Drain any pending wakeup bytes (nonblocking). Unix only.
    #[cfg(unix)]
    fn drain_wake(&self) {
        let mut reader = match self.wake_reader.lock() {
            Ok(reader) => reader,
            Err(poisoned) => poisoned.into_inner(),
        };
        let mut scratch = [0u8; 64];
        loop {
            match reader.read(&mut scratch) {
                Ok(0) | Err(_) => break,
                Ok(_) => {}
            }
        }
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
    /// Run CONNECT handshakes inline in the parking loop instead of on a
    /// spawned task. Only worth it with a single runtime worker: there is
    /// no parallelism to lose, and skipping the task hop saves ~20% CPU
    /// per connection. With several workers, spawning lets CONNACK writes
    /// proceed in parallel and sustains a higher connection rate.
    inline_handshake: bool,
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
/// per-connection mpsc channel. A single task waits on the parked sockets
/// with `poll(2)` (on Unix) and dispatches handshake/promotion work to
/// tracked tasks, creating a session only when bytes are ready. Waiting in
/// the kernel makes idle parked connections cost no CPU at all, however
/// many there are, and wakeups are immediate when a socket becomes
/// readable. The poll timeout is capped so handshake/keepalive deadlines
/// are still honoured promptly.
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
            inline_handshake: tokio::runtime::Handle::current().metrics().num_workers() <= 1,
        };
        // Shutdown must not wait out a long idle `poll`: wake the lot
        // through the same socketpair new work uses.
        {
            let token = config.shutdown_token.clone();
            let incoming = Arc::clone(&incoming);
            tokio::spawn(async move {
                token.cancelled().await;
                incoming.wake();
            });
        }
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

/// Bounds on work done per parking-loop iteration. Incoming items are
/// processed in bounded batches so sustained connection churn cannot
/// starve parked-socket activity (and vice versa: the wait below returns
/// as soon as any parked socket is readable).
const PARK_BATCH: usize = 64;
/// Pacing between bounded ownership-revalidation batches (and between
/// sweeps in the non-Unix fallback).
const PARK_POLL_TIMEOUT_MS: u64 = 100;
/// Upper bound on one wait when nothing (deadline, revalidation batch) is
/// due sooner. New work and shutdown wake the wait immediately, so this
/// only bounds how late an ownership-epoch change is noticed for silent
/// parked entries. Waking every 100 ms instead re-polled every parked
/// socket ten times a second for nothing.
const PARK_IDLE_WAIT_MS: u64 = 1_000;

/// Above this many ready entries, `probe_indices` rebuilds the parked
/// deque in one pass instead of removing entries one by one.
const PROBE_REMOVE_LIMIT: usize = 16;
/// Non-Unix fallback: probe every parked entry once per interval.
#[cfg(not(any(unix, target_family = "wasm")))]
const PARK_SWEEP_MS: u64 = 20;

/// Indices (into `parked`) of entries whose `revents` report readable,
/// error or hang-up. `revents` is indexed like `parked`.
#[cfg(any(unix, target_family = "wasm"))]
fn ready_indices(revents: impl Iterator<Item = i16>) -> Vec<usize> {
    revents
        .enumerate()
        .filter(|(_, revents)| *revents & (libc::POLLIN | libc::POLLERR | libc::POLLHUP) != 0)
        .map(|(index, _)| index)
        .collect()
}

fn entry_deadline(entry: &Parked) -> Option<tokio::time::Instant> {
    match entry {
        Parked::Handshake { deadline, .. } => Some(*deadline),
        Parked::Idle(session) => session.keepalive_deadline,
    }
}

/// Whole milliseconds from `now` until `deadline`, rounded up so a
/// positive sub-millisecond remainder yields 1 (truncating it to a zero
/// poll timeout would spin on immediate polls until the deadline
/// passes). Zero when the deadline has already passed.
fn ms_until(deadline: tokio::time::Instant, now: tokio::time::Instant) -> u64 {
    let duration = deadline.saturating_duration_since(now);
    let millis = duration.as_millis() as u64;
    if millis == 0 && !duration.is_zero() {
        1
    } else {
        millis
    }
}

/// Milliseconds until the nearest parked deadline, capped at
/// `PARK_IDLE_WAIT_MS`. Zero when a deadline has already passed.
fn poll_timeout_ms(parked: &VecDeque<Parked>) -> i32 {
    let now = tokio::time::Instant::now();
    let mut timeout = PARK_IDLE_WAIT_MS;
    for entry in parked {
        if let Some(deadline) = entry_deadline(entry) {
            timeout = timeout.min(ms_until(deadline, now));
            if timeout == 0 {
                break;
            }
        }
    }
    timeout.min(i32::MAX as u64) as i32
}

/// Indices of parked entries whose sockets were readable after a wait.
struct ParkWait {
    ready: Vec<usize>,
    /// Full-scan mode (non-Unix fallback): probe every entry once via
    /// `pop_front` rotation instead of indexed removals, which would be
    /// quadratic in the number of parked entries.
    scan_all: bool,
}

#[cfg(any(unix, target_family = "wasm"))]
fn entry_fd(entry: &Parked) -> i32 {
    match entry {
        Parked::Handshake { stream, .. } => stream.as_raw_fd(),
        Parked::Idle(session) => session.stream.as_raw_fd(),
    }
}

/// Wait until a parked socket is readable, new incoming work arrives, the
/// nearest deadline expires, or `timeout_ms` elapses (0 = non-blocking
/// readiness scan, used to interleave parked probes with incoming-work
/// batches). On Unix this blocks in `poll(2)` on a blocking-pool thread —
/// the kernel wakes it the instant any parked socket is readable, so idle
/// parked connections cost no syscalls and no CPU. Elsewhere, sleep to
/// the nearest deadline (capped) and probe every entry once.
///
/// A non-`EINTR` poll error is logged, backed off briefly, and reported
/// as an empty wait so the caller probes expired/rotating entries and
/// retries instead of spinning on zeroed results. Only a dead blocking
/// pool (runtime shutting down) returns `None`.
async fn wait_parked(
    parked: &VecDeque<Parked>,
    config: &ParkingConfig,
    timeout_ms: i32,
) -> Option<ParkWait> {
    #[cfg(unix)]
    {
        let wake_fd = config.incoming.wake_reader_fd();
        let mut fds: Vec<libc::pollfd> = Vec::with_capacity(parked.len() + 1);
        fds.push(libc::pollfd {
            fd: wake_fd,
            events: libc::POLLIN,
            revents: 0,
        });
        for entry in parked {
            fds.push(libc::pollfd {
                fd: entry_fd(entry),
                events: libc::POLLIN,
                revents: 0,
            });
        }
        // Under connection churn something is usually ready already: take a
        // non-blocking snapshot on this worker first and only hand the
        // blocking wait to the pool when nothing is. Each pool round trip
        // costs a futex wake on both sides, which profiled at ~30% of broker
        // CPU per connection under churn.
        let ready_now = unsafe { libc::poll(fds.as_mut_ptr(), fds.len() as _, 0) };
        if ready_now > 0 || timeout_ms == 0 {
            // No await happened on this path. Spend cooperative budget so a
            // sustained backlog or readiness stream yields to sessions
            // sharing this worker (e.g. answering PINGREQ) once the budget
            // runs out, without paying a reschedule on every wait (an
            // unconditional `yield_now` cost ~12% of connection rate).
            tokio::task::consume_budget().await;
            let revents = fds.iter().skip(1).map(|fd| fd.revents);
            return Some(ParkWait {
                ready: ready_indices(revents),
                scan_all: false,
            });
        }
        let polled = tokio::task::spawn_blocking(move || {
            loop {
                let result = unsafe { libc::poll(fds.as_mut_ptr(), fds.len() as _, timeout_ms) };
                if result >= 0 {
                    return Ok(fds.iter().map(|fd| fd.revents).collect::<Vec<_>>());
                }
                let error = std::io::Error::last_os_error();
                if error.raw_os_error() != Some(libc::EINTR) {
                    return Err(error);
                }
            }
        })
        .await
        .ok()?;
        let revents = match polled {
            Ok(revents) => revents,
            Err(error) => {
                error!(%error, "poll on parked sockets failed; backing off");
                tokio::time::sleep(Duration::from_millis(10)).await;
                return Some(ParkWait {
                    ready: Vec::new(),
                    scan_all: false,
                });
            }
        };
        Some(ParkWait {
            ready: ready_indices(revents.into_iter().skip(1)),
            scan_all: false,
        })
    }
    // WASI: one thread runs everything, so the wait cannot block in
    // `poll` itself. Hand the parked fds to the reactor in
    // `crate::wasm_stream` (which polls them along with every other
    // socket) and wake on readiness, new incoming work or the nearest
    // deadline. The reactor reports which fds fired, so no second
    // whole-set `poll` is needed: under WASI each `poll` call builds a
    // host pollable per fd, and re-polling every parked socket per
    // iteration made connection bursts quadratic (profiled at ~50% of
    // guest CPU while 1,000 clients connected).
    #[cfg(target_family = "wasm")]
    {
        let fds: Vec<i32> = parked.iter().map(entry_fd).collect();
        let fired = if timeout_ms > 0 {
            tokio::select! {
                fired = crate::wasm_stream::readable_any(fds.clone()) => Some(fired),
                _ = tokio::time::sleep(Duration::from_millis(timeout_ms as u64)) => None,
                _ = config.incoming.notified() => None,
            }
        } else {
            // Backlog: let sessions run between batches, and take a
            // readiness snapshot every few batches so a sustained
            // connection flood cannot starve readable parked entries.
            static BACKLOG_TURNS: std::sync::atomic::AtomicUsize =
                std::sync::atomic::AtomicUsize::new(0);
            tokio::task::yield_now().await;
            let turn = BACKLOG_TURNS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            if turn.is_multiple_of(8) {
                Some(Vec::new())
            } else {
                None
            }
        };
        let ready = match fired {
            // Reactor named the ready fds.
            Some(fired) if !fired.is_empty() => {
                crate::wasm_stream::note_progress();
                let fired: std::collections::HashSet<i32> = fired.into_iter().collect();
                fds.iter()
                    .enumerate()
                    .filter(|(_, fd)| fired.contains(fd))
                    .map(|(index, _)| index)
                    .collect()
            }
            // Spurious/failed reactor wake or backlog snapshot turn:
            // take one non-blocking snapshot.
            Some(_) => {
                let mut pollfds: Vec<libc::pollfd> = fds
                    .iter()
                    .map(|&fd| libc::pollfd {
                        fd,
                        events: libc::POLLIN,
                        revents: 0,
                    })
                    .collect();
                let result = unsafe { libc::poll(pollfds.as_mut_ptr(), pollfds.len() as _, 0) };
                if result < 0 {
                    let error = std::io::Error::last_os_error();
                    debug!(%error, "poll on parked sockets failed; probing all");
                    return Some(ParkWait {
                        ready: Vec::new(),
                        scan_all: true,
                    });
                }
                ready_indices(pollfds.iter().map(|fd| fd.revents))
            }
            // Deadline or new incoming work: nothing known readable;
            // deadlines and revalidation are handled by the caller.
            None => Vec::new(),
        };
        Some(ParkWait {
            ready,
            scan_all: false,
        })
    }
    #[cfg(not(any(unix, target_family = "wasm")))]
    {
        let timeout = Duration::from_millis(timeout_ms.max(0) as u64)
            .min(Duration::from_millis(PARK_SWEEP_MS));
        let _ = config;
        let _ = parked;
        tokio::time::sleep(timeout).await;
        Some(ParkWait {
            ready: Vec::new(),
            scan_all: true,
        })
    }
}

/// Entries revalidated per bounded rotation pass (see `parking_loop`).
const PARK_REVALIDATE_BATCH: usize = 256;

async fn parking_loop(config: ParkingConfig) {
    let mut parked: VecDeque<Parked> = VecDeque::new();
    let mut pending: VecDeque<Incoming> = VecDeque::new();
    // Earliest time the next bounded ownership-revalidation batch is due.
    let mut next_revalidate = tokio::time::Instant::now();
    // Silent entries (no deadline, never readable) can only go stale when
    // an owner generation is superseded or released. Revalidate them only
    // after that happens: one full rotation per epoch change, in bounded
    // batches, instead of re-reading every parked socket forever.
    let mut seen_epoch = config.state.ownership_epoch();
    let mut revalidate_remaining: usize = 0;

    loop {
        if config.shutdown_token.is_cancelled() {
            // Broker shutdown suppresses wills, matching active sessions.
            parked.clear();
            break;
        }

        // Bounded batch of newly arrived connections/sessions.
        if pending.is_empty() {
            let mut drained = Vec::new();
            config.incoming.drain_into(&mut drained);
            pending.extend(drained);
        }
        let mut processed = 0;
        while processed < PARK_BATCH {
            let Some(item) = pending.pop_front() else {
                break;
            };
            processed += 1;
            match item {
                Incoming::Raw { stream } => {
                    let entry = Parked::Handshake {
                        stream,
                        read_buf: BytesMut::new(),
                        deadline: tokio::time::Instant::now() + Duration::from_secs(10),
                    };
                    dispatch_probe(probe_parked(entry, &config), &config, &mut parked);
                }
                Incoming::Idle(session) => {
                    // Ownership may have moved between the handshake/worker
                    // claiming this generation and the entry reaching the
                    // lot; an epoch rotation already in progress would not
                    // cover it, so check once on entry.
                    if config
                        .state
                        .client_generation_is_current(&session.client_id, session.generation)
                    {
                        parked.push_back(Parked::Idle(*session));
                    }
                }
            }
        }
        if parked.is_empty() {
            if !pending.is_empty() {
                // More incoming work is queued: yield to the runtime,
                // then loop around to drain more of it.
                tokio::task::yield_now().await;
                continue;
            }
            // Nothing parked: wait for new incoming work or shutdown.
            tokio::select! {
                biased;
                _ = config.shutdown_token.cancelled() => {
                    parked.clear();
                    break;
                }
                _ = config.incoming.notified() => {}
                _ = tokio::time::sleep(Duration::from_millis(PARK_IDLE_WAIT_MS)) => {}
            }
            continue;
        }

        // Visit parked sockets after every incoming batch. With a
        // backlog the wait is a zero-timeout readiness scan, so batches
        // and parked probes interleave instead of the backlog starving
        // parked entries; without one, wait in the kernel until a parked
        // socket is readable (or a deadline expires). New incoming work
        // wakes the wait via the queue's wake socketpair.
        let epoch = config.state.ownership_epoch();
        if epoch != seen_epoch {
            seen_epoch = epoch;
            revalidate_remaining = parked.len();
        }
        let backlog = !pending.is_empty();
        let timeout_ms = if backlog {
            0
        } else {
            // Cap the wait by the next revalidation due time as well as
            // the nearest entry deadline: an early wake (readiness or
            // incoming work) must not postpone the ownership check by a
            // fresh full interval (~200 ms worst case otherwise).
            let timeout = poll_timeout_ms(&parked);
            if revalidate_remaining > 0 {
                let until_revalidate = ms_until(next_revalidate, tokio::time::Instant::now());
                timeout.min(until_revalidate.min(i32::MAX as u64) as i32)
            } else {
                timeout
            }
        };
        let Some(wait) = wait_parked(&parked, &config, timeout_ms).await else {
            // Blocking pool gone (runtime shutting down).
            break;
        };
        #[cfg(unix)]
        config.incoming.drain_wake();

        // Shutdown may have begun during the wait: stop before probing
        // or dispatching anything, so expiry during shutdown cannot
        // publish wills (shutdown suppresses them, as at the loop top).
        if config.shutdown_token.is_cancelled() {
            parked.clear();
            break;
        }

        if wait.scan_all {
            // Non-Unix fallback: probe each entry that was parked at
            // scan start exactly once, rotating via pop_front/push_back.
            // Indexed removals over the whole queue would shift the
            // deque quadratically (O(N^2) element moves at large N).
            for _ in 0..parked.len() {
                let Some(entry) = parked.pop_front() else {
                    break;
                };
                dispatch_probe(probe_parked(entry, &config), &config, &mut parked);
            }
            // A full scan probes every entry, which is the work the
            // revalidation deadline schedules: advance it here too.
            // Otherwise (non-Unix/WASI) the deadline stays in the past
            // forever, the computed wait is always 0 ms, and the loop
            // rescans parked sockets in a busy spin instead of
            // sleeping PARK_SWEEP_MS between sweeps.
            next_revalidate =
                tokio::time::Instant::now() + Duration::from_millis(PARK_POLL_TIMEOUT_MS);
            continue;
        }

        // Probe, after every wait (not just timeouts — unrelated
        // readiness must not keep an expired entry parked):
        // - readable entries from poll,
        // - entries whose deadline has passed (`probe_parked` performs
        //   the read-before-expire check itself),
        // - a bounded rotating batch of the oldest entries, at most
        //   once per poll-timeout interval. This revalidates client-ID
        //   ownership for silent entries that have no deadline (e.g.
        //   keep_alive=0): a takeover leaves them stale but unreadable,
        //   and `probe_parked` drops stale generations. Entries that
        //   stay push to the back, so the full set rotates through
        //   within ceil(N / PARK_REVALIDATE_BATCH) intervals.
        let mut indices = wait.ready;
        let now = tokio::time::Instant::now();
        indices.extend(
            parked
                .iter()
                .enumerate()
                .filter(|(_, entry)| entry_deadline(entry).is_some_and(|d| d <= now))
                .map(|(index, _)| index),
        );
        if revalidate_remaining > 0 && now >= next_revalidate {
            next_revalidate = now + Duration::from_millis(PARK_POLL_TIMEOUT_MS);
            let batch = parked
                .len()
                .min(PARK_REVALIDATE_BATCH)
                .min(revalidate_remaining);
            revalidate_remaining -= batch;
            indices.extend(0..batch);
        }
        indices.sort_unstable();
        indices.dedup();
        probe_indices(&mut parked, indices, &config);
    }
}

/// Probe the parked entries at `indices` (sorted, deduplicated). Entries
/// that stay parked move to the back, so the revalidation batch rotates.
fn probe_indices(parked: &mut VecDeque<Parked>, indices: Vec<usize>, config: &ParkingConfig) {
    // A few ready entries: remove them one by one. Descending order keeps
    // earlier removals from shifting entries still to probe.
    if indices.len() <= PROBE_REMOVE_LIMIT {
        for index in indices.into_iter().rev() {
            if let Some(entry) = parked.remove(index) {
                dispatch_probe(probe_parked(entry, config), config, parked);
            }
        }
        return;
    }
    // Many ready entries: each `remove` shifts up to half the deque, so
    // removing them one by one is O(ready x parked). Rebuild the deque in
    // one pass instead.
    let mut due = vec![false; parked.len()];
    for index in indices {
        if let Some(slot) = due.get_mut(index) {
            *slot = true;
        }
    }
    let entries = std::mem::take(parked);
    let mut probed = VecDeque::new();
    for (entry, due) in entries.into_iter().zip(due) {
        if due {
            dispatch_probe(probe_parked(entry, config), config, &mut probed);
        } else {
            parked.push_back(entry);
        }
    }
    parked.append(&mut probed);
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
    protocol_version: ProtocolVersion,
    client_id: String,
    clean_session: bool,
    keep_alive: u16,
    username: Option<String>,
    password: Option<String>,
    will: Option<crate::protocol::packet::WillMessage>,
    properties: ConnectProperties,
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
                        protocol_version,
                        client_id,
                        clean_start: clean_session,
                        keep_alive,
                        username,
                        password,
                        will,
                        properties,
                    })) => ProbeOutcome::Handshake(ConnectReady {
                        stream,
                        read_buf,
                        protocol_version,
                        client_id,
                        clean_session,
                        keep_alive,
                        username,
                        password,
                        will,
                        properties,
                    }),
                    Ok(Some(_)) => ProbeOutcome::Drop,
                    Ok(None) => {
                        // Incomplete CONNECT: bound retained bytes by the
                        // configured limit, and reject as soon as the
                        // declared frame size exceeds it. (A complete
                        // CONNECT above is accepted regardless of any
                        // pipelined bytes after it; those are subject to
                        // the session read limit once promoted.)
                        let oversized = crate::protocol::packet::frame_remaining_length(&read_buf)
                            .is_some_and(|remaining| remaining > config.max_read_buffer_size)
                            || read_buf.len() > config.max_read_buffer_size;
                        if oversized {
                            ProbeOutcome::Drop
                        } else {
                            ProbeOutcome::Stay(Parked::Handshake {
                                stream,
                                read_buf,
                                deadline,
                            })
                        }
                    }
                    Err(MqttError::UnsupportedProtocolVersion(_)) => {
                        // CONNACK with Reason 0x84 in v5 format, then close.
                        let packet = Packet::connack(
                            false,
                            reason_code::UNSUPPORTED_PROTOCOL_VERSION,
                            ProtocolVersion::Mqtt5,
                        );
                        let mut buffer = BytesMut::with_capacity(8);
                        packet.encode(&mut buffer);
                        let mut stream = stream;
                        let _ = stream.write_all(&buffer);
                        ProbeOutcome::Drop
                    }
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
            // Read before the deadline check: bytes already waiting (e.g. a
            // PINGREQ sent just before the deadline) promote the session,
            // which refreshes activity, instead of expiring a live client
            // whose probe was merely delayed by connection churn.
            match read_available(&mut session.stream, &mut session.read_buf, &mut scratch) {
                Ok(0) => ProbeOutcome::Expire(session),
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                    let expired = session
                        .keepalive_deadline
                        .is_some_and(|deadline| deadline <= tokio::time::Instant::now());
                    if expired {
                        ProbeOutcome::Expire(session)
                    } else {
                        ProbeOutcome::Stay(Parked::Idle(session))
                    }
                }
                Err(_) => ProbeOutcome::Expire(session),
                Ok(_) => ProbeOutcome::PromoteIdle(session),
            }
        }
    }
}

fn dispatch_probe(outcome: ProbeOutcome, config: &ParkingConfig, parked: &mut VecDeque<Parked>) {
    match outcome {
        ProbeOutcome::Stay(entry) => parked.push_back(entry),
        ProbeOutcome::Handshake(ready) if config.inline_handshake => {
            run_handshake(ready, config, parked)
        }
        ProbeOutcome::Handshake(ready) => spawn_handshake(ready, config.clone()),
        ProbeOutcome::PromoteIdle(session) => promote_idle(session, config.clone()),
        ProbeOutcome::Expire(session) => expire(session, config.clone(), false),
        ProbeOutcome::Drop => {}
    }
}

/// Run the CONNECT handshake inline in the parking loop (single-worker
/// runtimes, see `ParkingConfig::inline_handshake`). It is synchronous and
/// cheap: validation, an in-memory credential check and a small CONNACK
/// write to a fresh socket. On success the session goes straight back into
/// the lot; promotion paths spawn their own tasks.
fn run_handshake(ready: ConnectReady, config: &ParkingConfig, parked: &mut VecDeque<Parked>) {
    if let Some(entry) = handshake(
        ready.stream,
        ready.read_buf,
        ready.protocol_version,
        ready.client_id,
        ready.clean_session,
        ready.keep_alive,
        ready.username,
        ready.password,
        ready.will,
        ready.properties,
        config,
    ) {
        parked.push_back(entry);
    }
}

/// Run the CONNECT handshake on a tracked task so several workers can
/// complete handshakes in parallel. On success the resulting idle session
/// re-enters the lot through the incoming queue.
fn spawn_handshake(ready: ConnectReady, config: ParkingConfig) {
    let task_tracker = config.task_tracker.clone();
    task_tracker.spawn(async move {
        let mut parked = VecDeque::with_capacity(1);
        run_handshake(ready, &config, &mut parked);
        if let Some(Parked::Idle(session)) = parked.pop_front() {
            config.incoming.push(Incoming::Idle(Box::new(session)));
        }
    });
}

#[allow(clippy::too_many_arguments)]
fn handshake(
    mut stream: StdTcpStream,
    read_buf: BytesMut,
    protocol_version: ProtocolVersion,
    client_id: String,
    clean_session: bool,
    keep_alive: u16,
    username: Option<String>,
    password: Option<String>,
    will: Option<crate::protocol::packet::WillMessage>,
    properties: ConnectProperties,
    config: &ParkingConfig,
) -> Option<Parked> {
    let is_v5 = protocol_version.is_v5();
    let v3_connack = |rc: u8| Packet::connack(false, rc, ProtocolVersion::Mqtt311);
    let v5_connack_code = |rc: u8| Packet::connack(false, rc, ProtocolVersion::Mqtt5);

    if is_v5 {
        if client_id.is_empty() && !clean_session {
            let _ = send_connack(
                &mut stream,
                v5_connack_code(reason_code::CLIENT_IDENTIFIER_NOT_VALID),
            );
            return None;
        }
        if properties.authentication_method.is_some() {
            let _ = send_connack(
                &mut stream,
                v5_connack_code(reason_code::BAD_AUTHENTICATION_METHOD),
            );
            return None;
        }
    } else if !validate_client_id(&client_id) && !clean_session {
        let _ = send_connack(&mut stream, v3_connack(2));
        return None;
    }

    if config.auth_manager.is_enabled()
        && !config
            .auth_manager
            .authenticate(username.as_deref(), password.as_deref())
    {
        if is_v5 {
            let _ = send_connack(
                &mut stream,
                v5_connack_code(reason_code::BAD_USERNAME_OR_PASSWORD),
            );
        } else {
            let _ = send_connack(&mut stream, v3_connack(4));
        }
        return None;
    }

    let supplied_empty_id = client_id.is_empty();
    let client_id = if supplied_empty_id {
        Uuid::now_v7().to_string()
    } else {
        client_id
    };

    // Finish will validation before claiming ownership: the packet decoder
    // validates will-topic bytes, but `will_from_packet` revalidates the
    // lossy UTF-8 text, whose length can exceed the limit here. A CONNECT
    // rejected at this point must not supersede a live parked connection.
    if will_from_packet(will.clone()).is_err() {
        return None;
    }

    // Claim ownership of this client ID: any parked entry for the same ID
    // now holds a stale generation and will be dropped on its next probe.
    let generation = config.state.claim_client_generation(&client_id);
    let connection_seq = config.state.note_new_connection(&client_id, clean_session);

    // Expired prior sessions do not count as resumable sessions.
    config.state.prune_expired_session(&client_id);
    let prior_session_state = config.state.get_session_state(&client_id).is_some();
    let prior_session =
        !clean_session && (prior_session_state || config.state.subscription_count(&client_id) > 0);

    // A persistent session with in-flight messages needs the full CONNECT
    // path so it can resend them. Re-encode CONNECT (version, flags and
    // properties preserved) and prepend any bytes the client already
    // pipelined after it.
    if !clean_session && prior_session_state {
        let mut raw = BytesMut::with_capacity(read_buf.len() + 64);
        Packet::Connect {
            protocol_version,
            keep_alive,
            client_id,
            clean_start: clean_session,
            username,
            password,
            will,
            properties,
        }
        .encode(&mut raw);
        raw.extend_from_slice(&read_buf);
        promote_raw(stream, raw, generation, config.clone());
        return None;
    }

    let will_message = match will_from_packet(will) {
        Ok(will) => will,
        Err(_) => return None,
    };

    let mut existing_subscriptions = config.state.subscription_count(&client_id);
    if clean_session && existing_subscriptions > 0 {
        config
            .state
            .remove_client_subscriptions_if_current(&client_id, generation);
        config
            .state
            .remove_session_state_if_current(&client_id, Some(generation));
        existing_subscriptions = 0;
    }

    // CONNACK: 3.1.1 return-code form, or 5.0 reason-code form with the
    // broker's negotiation properties.
    let connack = if is_v5 {
        let mut props = ConnackProperties::default();
        if supplied_empty_id {
            props.assigned_client_identifier = Some(client_id.clone());
        }
        props.receive_maximum = Some(SERVER_RECEIVE_MAXIMUM);
        props.retain_available = Some(1);
        props.maximum_packet_size = Some(config.max_read_buffer_size as u32);
        props.topic_alias_maximum = Some(SERVER_TOPIC_ALIAS_MAXIMUM);
        props.wildcard_subscription_available = Some(1);
        props.subscription_identifiers_available = Some(1);
        props.shared_subscription_available = Some(1);
        if properties.request_response_information.unwrap_or(false) {
            props.response_information = Some("serengeti".to_string());
        }
        Packet::ConnAck {
            session_present: prior_session,
            reason_code: reason_code::SUCCESS,
            protocol_version,
            properties: props,
        }
    } else {
        Packet::connack(prior_session, 0, ProtocolVersion::Mqtt311)
    };
    if send_connack(&mut stream, connack).is_err() {
        config
            .state
            .release_client_generation(&client_id, generation);
        return None;
    }

    let now = tokio::time::Instant::now();
    let keepalive_deadline = if keep_alive > 0 {
        Some(now + Duration::from_secs_f64(keep_alive as f64 * 1.5))
    } else {
        None
    };

    let session_expiry_interval = if is_v5 {
        properties.session_expiry_interval.unwrap_or(0)
    } else if clean_session {
        0
    } else {
        u32::MAX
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
        protocol_version,
        session_expiry_interval,
        receive_maximum: properties.receive_maximum.unwrap_or(u16::MAX),
        maximum_packet_size: properties.maximum_packet_size.unwrap_or(u32::MAX),
        topic_alias_maximum: properties.topic_alias_maximum.unwrap_or(0),
        request_problem_information: properties.request_problem_information.unwrap_or(true),
        inbound_topic_aliases: std::collections::HashMap::new(),
        outbound_topic_aliases: std::collections::HashMap::new(),
        next_outbound_alias: 1,
        connection_seq,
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

fn send_connack(stream: &mut StdTcpStream, packet: Packet) -> io::Result<()> {
    let mut buffer = BytesMut::with_capacity(16);
    packet.encode(&mut buffer);
    stream.write_all(&buffer)
}

fn promote_idle(parked: ParkedSession, config: ParkingConfig) {
    config.task_tracker.spawn(async move {
        let Some(session) = Session::<DefaultStream>::resume(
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

fn promote_raw(stream: StdTcpStream, read_buf: BytesMut, generation: u64, config: ParkingConfig) {
    config.task_tracker.spawn(async move {
        let _ = stream.set_nonblocking(true);
        let stream = match DefaultStream::from_std(stream) {
            Ok(stream) => stream,
            Err(e) => {
                error!("Failed to resume persistent connection: {}", e);
                return;
            }
        };
        let session = Session::from_raw(
            stream,
            read_buf,
            generation,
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

fn expire(mut parked: ParkedSession, config: ParkingConfig, suppress_will: bool) {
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

    // MQTT 5.0 keep-alive expiry: DISCONNECT 0x8D before the socket
    // is dropped (best effort; the peer may already be gone).
    if parked.protocol_version.is_v5() {
        let packet = Packet::Disconnect {
            reason_code: reason_code::KEEP_ALIVE_TIMEOUT,
            properties: Default::default(),
            protocol_version: ProtocolVersion::Mqtt5,
        };
        let mut buffer = BytesMut::with_capacity(8);
        packet.encode(&mut buffer);
        let _ = parked.stream.write_all(&buffer);
    }

    // A clean session with no will has nothing to clean up: it was never
    // registered and owns no subscriptions or in-flight state. Dropping the
    // socket is enough, and avoids allocating a Session for every short-lived
    // connection (important for connection-rate workloads).
    if parked.will_message.is_none() {
        // Persistence is keyed on the effective expiry alone (see
        // Session::session_persists): a Clean Start=1 connection
        // with a positive MQTT 5.0 expiry still persists.
        let persists = parked.session_expiry_interval > 0;
        if persists {
            let state = config.state.clone();
            let client_id = parked.client_id;
            let generation = parked.generation;
            let expiry = parked.session_expiry_interval;
            config.task_tracker.spawn(async move {
                // Conditional commit: if a newer connection claimed the ID
                // after the advisory check above, this empty snapshot must
                // not overwrite its state.
                state.store_session_state_if_current(
                    client_id.clone(),
                    Some(generation),
                    crate::broker::state::SessionState {
                        clean_session: false,
                        in_flight_messages: Default::default(),
                        queued_messages: Default::default(),
                        expires_at_ms: if expiry == u32::MAX {
                            0
                        } else {
                            now_ms().saturating_add(u64::from(expiry) * 1000)
                        },
                        session_expiry_interval: expiry,
                    },
                );
                state.release_client_generation(&client_id, generation);
            });
        } else {
            config
                .state
                .release_client_generation(&parked.client_id, parked.generation);
        }
        return;
    }

    config.task_tracker.spawn(async move {
        if let Some(session) = Session::<DefaultStream>::resume(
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
