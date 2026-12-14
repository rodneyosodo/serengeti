//! WebAssembly (`wasm32-wasip1` / `wasm32-wasip2`) TCP stream adapter.
//!
//! Tokio's `net` feature is unavailable on `target_family = "wasm"`
//! (Tokio only supports `sync`, `macros`, `io-util`, `rt` and `time`
//! there), so sessions cannot use `tokio::net::TcpStream`. Rust's
//! `std::net::TcpStream` *is* available under WASI (preview 2 sockets
//! under Wasmtime, preview 1 sockets under older runtimes), but its
//! reads/writes are blocking. This adapter wraps a non-blocking std
//! stream as a Tokio `AsyncRead`/`AsyncWrite`: a `WouldBlock`
//! registers the task waker with a wake deadline and returns
//! `Poll::Pending`; the [`spawn_ticker`] task wakes due wakers every
//! millisecond so the current-thread runtime re-polls the sockets.
//!
//! CPU: readiness has no host notification under WASI std sockets, so
//! this is a busy-poll reactor — but a *backing-off* one. Each stream
//! doubles its poll interval on consecutive `WouldBlock`s (2 ms →
//! 100 ms cap) and resets to 2 ms on any successful read/write.
//! Active streams therefore keep the old ~2 ms readiness latency,
//! while idle subscribed clients (the common case: sessions parked
//! in a pending read) drop from 500 wake-ups/s each to 10/s, which
//! is most of the idle-CPU gap to the native `poll(2)` path. The
//! trade-off is up to ~100 ms extra latency for the first packet
//! after a fully idle period on that connection; MQTT keep-alive
//! timescales are seconds, so this is not observable in practice.

use crate::broker::SessionStream;
use std::io::{self, Read, Write};
use std::net::TcpStream as StdTcpStream;
use std::pin::Pin;
use std::sync::{Mutex, OnceLock};
use std::task::{Context, Poll, Waker};
use std::time::{Duration, Instant};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

/// Poll interval right after progress on a stream.
const BACKOFF_BASE: Duration = Duration::from_millis(2);
/// Poll interval cap for a stream that keeps seeing `WouldBlock`.
const BACKOFF_MAX: Duration = Duration::from_millis(100);

static WAKERS: OnceLock<Mutex<Vec<(Instant, Waker)>>> = OnceLock::new();

fn registry() -> &'static Mutex<Vec<(Instant, Waker)>> {
    WAKERS.get_or_init(|| Mutex::new(Vec::new()))
}

/// Register `waker` to be woken at `deadline`.
fn register(waker: &Waker, deadline: Instant) {
    if let Ok(mut wakers) = registry().lock() {
        wakers.push((deadline, waker.clone()));
    }
}

/// Wake every registered task whose deadline has passed. Returns
/// the next pending deadline, if any.
fn wake_due() -> Option<Instant> {
    let now = Instant::now();
    let mut next: Option<Instant> = None;
    if let Ok(mut wakers) = registry().lock() {
        let mut i = 0;
        while i < wakers.len() {
            if wakers[i].0 <= now {
                let (_, waker) = wakers.swap_remove(i);
                waker.wake();
            } else {
                next = Some(match next {
                    Some(n) => n.min(wakers[i].0),
                    None => wakers[i].0,
                });
                i += 1;
            }
        }
    }
    next
}

/// Start the polling ticker that drives [`WasiTcpStream`] readiness.
/// Must be called from within the Tokio runtime (once, at startup).
/// The ticker sleeps until the next wake deadline (capped at 20 ms
/// so newly registered short deadlines are noticed promptly):
/// with every stream backed off, the ticker itself wakes ~50×/s
/// instead of 1000×/s, which matters because each guest sleep/wake
/// cycle is a host transition under Wasmtime.
///
/// Idempotent: only the first call spawns a ticker, so both the CLI
/// and embedders calling `Broker::run` directly (possibly several
/// brokers in one runtime) share exactly one servicing task.
pub fn spawn_ticker() {
    static STARTED: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
    if STARTED.swap(true, std::sync::atomic::Ordering::SeqCst) {
        return;
    }
    tokio::spawn(async move {
        loop {
            let next = wake_due();
            let now = Instant::now();
            let sleep = match next {
                Some(deadline) => deadline
                    .saturating_duration_since(now)
                    .clamp(Duration::from_millis(1), Duration::from_millis(20)),
                None => Duration::from_millis(20),
            };
            tokio::time::sleep(sleep).await;
        }
    });
}

/// A non-blocking `std::net::TcpStream` exposed as Tokio async IO,
/// with per-stream adaptive poll backoff (see module docs).
pub struct WasiTcpStream {
    inner: StdTcpStream,
    backoff: Duration,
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
            backoff: BACKOFF_BASE,
        })
    }

    pub fn into_inner(self) -> StdTcpStream {
        self.inner
    }

    /// Current poll interval expires; grow it for the next attempt.
    fn register_pending(&mut self, waker: &Waker) {
        register(waker, Instant::now() + self.backoff);
        self.backoff = (self.backoff * 2).min(BACKOFF_MAX);
    }

    fn note_progress(&mut self) {
        self.backoff = BACKOFF_BASE;
    }
}

impl SessionStream for WasiTcpStream {
    fn from_std(stream: StdTcpStream) -> io::Result<Self> {
        Self::new(stream)
    }

    fn into_std(self) -> StdTcpStream {
        self.inner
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
                if n > 0 {
                    self.note_progress();
                }
                buf.advance(n);
                Poll::Ready(Ok(()))
            }
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                self.register_pending(cx.waker());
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
                if n > 0 {
                    self.note_progress();
                }
                Poll::Ready(Ok(n))
            }
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                self.register_pending(cx.waker());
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
