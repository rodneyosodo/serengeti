//! WebAssembly (`wasm32-wasip1` / `wasm32-wasip2`) TCP stream adapter.
//!
//! Tokio's `net` feature is unavailable on `target_family = "wasm"`
//! (Tokio only supports `sync`, `macros`, `io-util`, `rt` and `time`
//! there), so sessions cannot use `tokio::net::TcpStream`. Rust's
//! `std::net::TcpStream` *is* available under WASI (preview 2 sockets
//! under Wasmtime, preview 1 sockets under older runtimes), but its
//! reads/writes are blocking. This adapter wraps a non-blocking std
//! stream as a Tokio `AsyncRead`/`AsyncWrite`: a `WouldBlock`
//! registers the task waker and the socket's fd with the reactor and
//! returns `Poll::Pending`.
//!
//! Readiness comes from one reactor task ([`spawn_ticker`]) that waits
//! in `poll()` (wasi-libc maps it onto `wasi:io/poll`) on every fd that
//! a task is blocked on: session streams, the listener (see
//! [`readable`]) and parked connections (see [`readable_any`]).
//!
//! The runtime is single-threaded, so blocking in `poll` stalls every
//! other task and timer. The reactor therefore blocks only when no
//! socket made progress since its previous turn (nothing else is doing
//! I/O, so tasks are waiting on sockets or timers), and then for at most
//! [`MAX_BLOCK`]; that bounds timer lateness, and broker timers are
//! keep-alive/park/will scale (hundreds of ms to seconds). While sockets
//! are making progress it takes a zero-timeout readiness snapshot and
//! yields, so a busy broker is never stalled. A ready socket wakes its
//! task immediately instead of after a backed-off poll interval, and an
//! idle broker makes ~1/[`MAX_BLOCK`] host calls per second instead of
//! one `read` per socket per backoff interval.

use crate::broker::SessionStream;
use std::future::Future;
use std::io::{self, Read, Write};
use std::net::TcpStream as StdTcpStream;
use std::os::fd::AsRawFd;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, OnceLock};
use std::task::{Context, Poll, Waker};
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::sync::Notify;

/// Longest the reactor blocks in `poll` while the broker is idle.
const MAX_BLOCK: Duration = Duration::from_millis(200);

/// One waiting future's interest: any of `fds` becoming ready wakes it.
struct Registration {
    fds: Vec<i32>,
    events: i16,
    waker: Waker,
    /// Record which fds fired for this token (see [`readable_any`]).
    report: bool,
}

type Waiting = std::collections::HashMap<u64, Registration>;

struct Reactor {
    /// Registrations keyed by owner token: one per waiting future, so a
    /// dropped future (e.g. the losing branch of a `select!`) removes
    /// exactly its entry, and replacing or removing one is O(1).
    waiting: Mutex<Waiting>,
    /// Signalled when the first registration arrives, so an idle reactor
    /// with nothing to poll sleeps on this instead of spinning.
    registered: Notify,
    /// Successful socket reads/writes. Unchanged across a reactor turn
    /// means no task is making I/O progress, so blocking is safe.
    progress: AtomicU64,
    next_token: AtomicU64,
    /// Ready fds per reporting token, taken by the woken [`Readable`].
    fired: Mutex<std::collections::HashMap<u64, Vec<i32>>>,
}

fn reactor() -> &'static Reactor {
    static REACTOR: OnceLock<Reactor> = OnceLock::new();
    REACTOR.get_or_init(|| Reactor {
        waiting: Mutex::new(Waiting::new()),
        registered: Notify::new(),
        progress: AtomicU64::new(0),
        next_token: AtomicU64::new(1),
        fired: Mutex::new(std::collections::HashMap::new()),
    })
}

fn lock_waiting() -> std::sync::MutexGuard<'static, Waiting> {
    match reactor().waiting.lock() {
        Ok(guard) => guard,
        Err(poisoned) => poisoned.into_inner(),
    }
}

fn lock_fired() -> std::sync::MutexGuard<'static, std::collections::HashMap<u64, Vec<i32>>> {
    match reactor().fired.lock() {
        Ok(guard) => guard,
        Err(poisoned) => poisoned.into_inner(),
    }
}

fn new_token() -> u64 {
    reactor().next_token.fetch_add(1, Ordering::Relaxed)
}

/// Register interest in `events` on each fd under `token`, replacing any
/// earlier registration with the same token.
fn register(token: u64, fds: &[i32], events: i16, waker: &Waker, report: bool) {
    let mut waiting = lock_waiting();
    let was_empty = waiting.is_empty();
    match waiting.get_mut(&token) {
        // Re-registration (a task polled again): reuse the fd buffer.
        Some(entry) => {
            entry.fds.clear();
            entry.fds.extend_from_slice(fds);
            entry.events = events;
            if !entry.waker.will_wake(waker) {
                entry.waker = waker.clone();
            }
            entry.report = report;
        }
        None => {
            waiting.insert(
                token,
                Registration {
                    fds: fds.to_vec(),
                    events,
                    waker: waker.clone(),
                    report,
                },
            );
        }
    }
    drop(waiting);
    if was_empty {
        reactor().registered.notify_one();
    }
}

fn is_registered(token: u64) -> bool {
    lock_waiting().contains_key(&token)
}

fn deregister(token: u64) {
    lock_waiting().remove(&token);
    lock_fired().remove(&token);
}

/// Record socket progress made outside [`WasiTcpStream`] (accepts,
/// parked-connection reads, handshake replies), so the reactor does not
/// block in `poll` while that work's follow-up tasks are runnable.
pub(crate) fn note_progress() {
    reactor().progress.fetch_add(1, Ordering::Relaxed);
}

/// One reactor turn: `poll` the registered fds for up to `timeout_ms` and
/// wake (and remove) every registration with a ready fd.
fn poll_once(timeout_ms: i32) {
    let mut fds: Vec<libc::pollfd> = Vec::new();
    let mut tokens: Vec<u64> = Vec::new();
    for (&token, entry) in lock_waiting().iter() {
        for &fd in &entry.fds {
            fds.push(libc::pollfd {
                fd,
                events: entry.events,
                revents: 0,
            });
            tokens.push(token);
        }
    }
    let result = unsafe { libc::poll(fds.as_mut_ptr(), fds.len() as _, timeout_ms) };
    let mut waiting = lock_waiting();
    if result < 0 {
        // No readiness information (e.g. an fd closed under us): wake
        // everyone so each task retries its own operation and re-registers.
        for (_, entry) in waiting.drain() {
            entry.waker.wake();
        }
        return;
    }
    if result == 0 {
        return;
    }
    // A waiter is done once any of its fds is ready: remove its entry
    // and wake it once. A token re-registered while `poll` ran may now
    // watch other fds; waking it is then a harmless spurious wake (every
    // caller re-checks its sockets non-blockingly).
    let mut fired = lock_fired();
    let mut woken: Vec<Registration> = Vec::new();
    for (pollfd, &token) in fds.iter().zip(&tokens) {
        if pollfd.revents == 0 {
            continue;
        }
        let report = match waiting.remove(&token) {
            Some(entry) => {
                let report = entry.report;
                woken.push(entry);
                report
            }
            // Already woken by an earlier fd this turn: only record.
            None => fired.contains_key(&token),
        };
        if report {
            fired.entry(token).or_default().push(pollfd.fd);
        }
    }
    drop(fired);
    drop(waiting);
    for entry in woken {
        entry.waker.wake();
    }
}

/// Start the reactor task that drives [`WasiTcpStream`], [`readable`] and
/// [`readable_any`]. Must be called from within the Tokio runtime.
///
/// Idempotent while a reactor task is alive: the CLI and embedders that
/// call `Broker::run` directly (possibly several brokers in one runtime)
/// share one servicing task. If that task has ended because its runtime
/// was dropped, the next call starts a new one in the current runtime.
pub fn spawn_ticker() {
    static TICKER: Mutex<Option<tokio::task::JoinHandle<()>>> = Mutex::new(None);
    let mut ticker = TICKER
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    if ticker.as_ref().is_some_and(|handle| !handle.is_finished()) {
        return;
    }
    *ticker = Some(tokio::spawn(async move {
        let mut seen_progress = reactor().progress.load(Ordering::Relaxed);
        loop {
            if lock_waiting().is_empty() {
                reactor().registered.notified().await;
                continue;
            }
            let progress = reactor().progress.load(Ordering::Relaxed);
            let timeout_ms = if progress == seen_progress {
                MAX_BLOCK.as_millis() as i32
            } else {
                0
            };
            seen_progress = progress;
            poll_once(timeout_ms);
            // Let woken tasks (and timers) run before the next turn.
            tokio::task::yield_now().await;
        }
    }));
}

/// Future that resolves once any of `fds` is readable (or reports an
/// error/hang-up), or after a spurious reactor wake. It yields the fds the
/// reactor saw ready when created by [`readable_any`] (empty after a
/// spurious wake or a failed `poll`); callers re-check their sockets
/// non-blockingly afterwards.
pub struct Readable {
    token: u64,
    fds: Vec<i32>,
    registered: bool,
    report: bool,
}

impl Future for Readable {
    type Output = Vec<i32>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Vec<i32>> {
        if self.registered {
            // Woken by the reactor (it removed our entries) or polled
            // again by a `select!`: either way, let the caller re-check.
            if !is_registered(self.token) {
                self.registered = false;
                return Poll::Ready(lock_fired().remove(&self.token).unwrap_or_default());
            }
        }
        register(self.token, &self.fds, libc::POLLIN, cx.waker(), self.report);
        self.registered = true;
        Poll::Pending
    }
}

impl Drop for Readable {
    fn drop(&mut self) {
        if self.registered || self.report {
            deregister(self.token);
        }
    }
}

/// Wait until `fd` is readable (for a listener: a connection is pending).
pub fn readable(fd: i32) -> Readable {
    Readable {
        token: new_token(),
        fds: vec![fd],
        registered: false,
        report: false,
    }
}

/// Wait until any of `fds` is readable.
pub fn readable_any(fds: Vec<i32>) -> Readable {
    Readable {
        token: new_token(),
        fds,
        registered: false,
        report: true,
    }
}

/// A non-blocking `std::net::TcpStream` exposed as Tokio async IO,
/// driven by the reactor (see module docs).
pub struct WasiTcpStream {
    inner: StdTcpStream,
    /// Reactor registration token for this stream's pending read/write.
    token: u64,
}

impl WasiTcpStream {
    /// Wrap a std stream for async polling. The stream is put into
    /// non-blocking mode first: a blocking stream would stall the
    /// whole current-thread runtime (ticker and timers included) on
    /// its first empty read instead of returning `Poll::Pending`.
    pub fn new(stream: StdTcpStream) -> io::Result<Self> {
        stream.set_nonblocking(true)?;
        Ok(Self {
            inner: stream,
            token: new_token(),
        })
    }

    pub fn into_inner(self) -> StdTcpStream {
        deregister(self.token);
        // `Drop` would deregister again; skip it and move the stream out.
        let this = std::mem::ManuallyDrop::new(self);
        unsafe { std::ptr::read(&this.inner) }
    }

    /// Reads and writes on one stream are driven by one task (sessions
    /// own their stream), so one token covers both directions: the
    /// latest pending operation's interest replaces the previous one.
    fn register_pending(&self, events: i16, waker: &Waker) {
        register(self.token, &[self.inner.as_raw_fd()], events, waker, false);
    }
}

impl Drop for WasiTcpStream {
    fn drop(&mut self) {
        deregister(self.token);
    }
}

impl SessionStream for WasiTcpStream {
    fn from_std(stream: StdTcpStream) -> io::Result<Self> {
        Self::new(stream)
    }

    fn into_std(self) -> StdTcpStream {
        self.into_inner()
    }
}

impl AsyncRead for WasiTcpStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        match self.inner.read(buf.initialize_unfilled()) {
            Ok(n) => {
                note_progress();
                buf.advance(n);
                Poll::Ready(Ok(()))
            }
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                self.register_pending(libc::POLLIN, cx.waker());
                Poll::Pending
            }
            Err(e) => Poll::Ready(Err(e)),
        }
    }
}

impl AsyncWrite for WasiTcpStream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        match self.inner.write(buf) {
            Ok(n) => {
                note_progress();
                Poll::Ready(Ok(n))
            }
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                self.register_pending(libc::POLLOUT, cx.waker());
                Poll::Pending
            }
            Err(e) => Poll::Ready(Err(e)),
        }
    }

    fn poll_flush(mut self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(self.inner.flush())
    }

    fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(self.inner.shutdown(std::net::Shutdown::Both))
    }
}
