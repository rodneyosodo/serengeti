//! Broker core: listener binding, accept/serve lifecycle, routing, sessions,
//! shared state and the topic trie.
//!
//! Most embedders should use [`crate::embedded::EmbeddedBroker`], which wraps
//! [`Broker`] with a dedicated runtime thread. Use [`Broker::bind`] and
//! [`Broker::serve`] directly when you want to own the Tokio runtime or
//! listener lifecycle.

use crate::auth::AuthManager;
use crate::storage::RetainedStorage;
use parking::{Incoming, IncomingQueue, ParkingLot};

/// Internal connection parking loop and queue.
pub mod parking;
/// Message routing and per-subscription delivery adjustment.
pub mod router;
mod session;
/// Broker state: subscriptions, retained storage, sessions and client registry.
pub mod state;
/// Topic trie for wildcard subscription matching.
pub mod trie;

/// An individual MQTT client connection session.
pub use session::Session;
#[cfg(target_family = "wasm")]
pub(crate) use session::SessionStream;
/// Thread-safe shared broker state.
pub use state::BrokerState;

#[cfg(not(target_family = "wasm"))]
use socket2::{Domain, Protocol, Socket, Type};
use std::sync::Arc;
#[cfg(not(target_family = "wasm"))]
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;
use tracing::{debug, info};

/// MQTT broker coordinator.
///
/// A `Broker` can be cloned cheaply; clones share state and authentication.
/// Use [`Broker::run`] to bind and serve with a shutdown token, or
/// [`Broker::bind`] + [`Broker::serve`] when you need the bound port before
/// serving.
///
/// ```no_run
/// use serengeti::broker::Broker;
/// use tokio_util::sync::CancellationToken;
///
/// # async fn run() -> Result<(), Box<dyn std::error::Error>> {
/// let broker = Broker::new();
/// let shutdown = CancellationToken::new();
/// broker
///     .run(
///         "127.0.0.1:1883",
///         524_288,   // socket buffer size
///         1024,      // listen backlog
///         10_485_760, // max read buffer
///         1_048_576, // max retained-delivery buffer
///         100,       // max packet errors
///         5,         // send timeout (seconds)
///         shutdown,
///     )
///     .await?;
/// # Ok(())
/// # }
/// ```
#[derive(Clone)]
pub struct Broker {
    state: BrokerState,
    auth_manager: AuthManager,
}

/// A bound MQTT listener, created by [`Broker::bind`] and passed to
/// [`Broker::serve`]. Exposing the bound listener lets embedders listen
/// on port 0 (an OS-assigned port) and learn the real address before the
/// accept loop starts.
pub struct BoundBroker {
    #[cfg(not(target_family = "wasm"))]
    listener: TcpListener,
    #[cfg(target_family = "wasm")]
    listener: std::net::TcpListener,
    local_addr: std::net::SocketAddr,
}

impl BoundBroker {
    /// The socket address the listener is actually bound to.
    pub fn local_addr(&self) -> std::net::SocketAddr {
        self.local_addr
    }
}

impl Broker {
    /// Create a broker with in-memory retained storage and authentication disabled.
    pub fn new() -> Self {
        Self {
            state: BrokerState::new(),
            auth_manager: AuthManager::new(),
        }
    }

    /// Create a broker using the supplied retained-message storage backend.
    pub fn with_storage(storage: Arc<dyn RetainedStorage + Send + Sync>) -> Self {
        Self {
            state: BrokerState::with_storage(storage),
            auth_manager: AuthManager::new(),
        }
    }

    /// Create a broker with authentication/ACLs and a retained-storage backend.
    pub fn with_auth_and_storage(
        auth_manager: AuthManager,
        storage: Arc<dyn RetainedStorage + Send + Sync>,
    ) -> Self {
        Self {
            state: BrokerState::with_storage(storage),
            auth_manager,
        }
    }

    /// Bind an MQTT listener without serving yet. Call this from inside a
    /// Tokio runtime context on native targets.
    pub fn bind(
        &self,
        addr: &str,
        buffer_size: usize,
        socket_backlog: isize,
    ) -> Result<BoundBroker, Box<dyn std::error::Error>> {
        let addr: std::net::SocketAddr = addr.parse()?;
        // Native: socket2 listener with tuned buffers, converted to a
        // Tokio listener. Wasm: plain std listener (no socket2/Tokio
        // net below WASI sockets); buffer tuning and reuse options are
        // not exposed there, so they are silently skipped.
        #[cfg(not(target_family = "wasm"))]
        let listener = {
            let domain = match addr {
                std::net::SocketAddr::V4(_) => Domain::IPV4,
                std::net::SocketAddr::V6(_) => Domain::IPV6,
            };
            let socket = Socket::new(domain, Type::STREAM, Some(Protocol::TCP))?;

            socket.set_reuse_address(true)?;

            socket.set_recv_buffer_size(buffer_size)?;
            socket.set_send_buffer_size(buffer_size)?;

            socket.bind(&addr.into())?;

            socket.listen(socket_backlog as i32)?;
            socket.set_nonblocking(true)?;

            TcpListener::from_std(socket.into())?
        };
        #[cfg(target_family = "wasm")]
        let listener = {
            let _ = (buffer_size, socket_backlog);
            let listener = std::net::TcpListener::bind(addr)?;
            listener.set_nonblocking(true)?;
            listener
        };
        let local_addr = listener.local_addr()?;
        Ok(BoundBroker {
            listener,
            local_addr,
        })
    }

    /// Bind `addr` and serve MQTT clients until `shutdown_token` is cancelled.
    ///
    /// This is the high-level async entry point for custom runtimes; see
    /// [`Broker::bind`] + [`Broker::serve`] for two-phase startup.
    #[allow(clippy::too_many_arguments)]
    pub async fn run(
        &self,
        addr: &str,
        buffer_size: usize,
        socket_backlog: isize,
        max_read_buffer_size: usize,
        max_retained_buffer_size: usize,
        max_packet_errors: usize,
        message_send_timeout: usize,
        shutdown_token: CancellationToken,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let listener = self.bind(addr, buffer_size, socket_backlog)?;
        self.serve(
            listener,
            buffer_size,
            max_read_buffer_size,
            max_retained_buffer_size,
            max_packet_errors,
            message_send_timeout,
            shutdown_token,
        )
        .await
    }

    /// Accept and serve MQTT sessions on an already-bound listener until
    /// `shutdown_token` is cancelled, then wait for active sessions to finish.
    ///
    /// Returns once the listener stops and all tracked session tasks complete.
    #[allow(clippy::too_many_arguments)]
    pub async fn serve(
        &self,
        listener: BoundBroker,
        buffer_size: usize,
        max_read_buffer_size: usize,
        max_retained_buffer_size: usize,
        max_packet_errors: usize,
        message_send_timeout: usize,
        shutdown_token: CancellationToken,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let BoundBroker {
            listener,
            local_addr,
        } = listener;
        info!("MQTT Broker listening on {}", local_addr);

        // Wasm sessions poll std sockets via registered wakers; the
        // ticker that services them must be part of the broker
        // lifecycle, not the CLI, or embedders calling `run`
        // directly get sessions that never wake from a pending read.
        #[cfg(target_family = "wasm")]
        crate::wasm_stream::spawn_ticker();

        let task_tracker = TaskTracker::new();
        // The parking loop runs on a child token so an accept-loop failure
        // can stop it (and join it) before `run` returns, instead of
        // detaching it to outlive this call.
        let parking_token = shutdown_token.child_token();
        let parking = ParkingLot::new(
            self.state.clone(),
            buffer_size,
            max_read_buffer_size,
            max_retained_buffer_size,
            max_packet_errors,
            message_send_timeout,
            self.auth_manager.clone(),
            parking_token.clone(),
            task_tracker.clone(),
        );
        let park_tx = parking.sender();

        let accept_result = tokio::select! {
            result = self.accept_loop(&listener, shutdown_token.clone(), park_tx) => result,
            _ = shutdown_token.cancelled() => {
                info!("Shutdown signal received, stopping accept loop");
                Ok(())
            }
        };

        parking_token.cancel();

        // Wait for the parking loop first: it can spawn tracked work
        // (handshakes, promotions, expiry cleanup). Closing/waiting the
        // tracker first could return before a late spawn, cutting that
        // work off when the runtime shuts down.
        parking.wait().await;
        task_tracker.close();

        info!("Waiting for all active sessions to complete...");
        task_tracker.wait().await;

        accept_result?;

        info!("All sessions completed");
        Ok(())
    }

    #[cfg(not(target_family = "wasm"))]
    async fn accept_loop(
        &self,
        listener: &TcpListener,
        shutdown_token: CancellationToken,
        park_tx: Arc<IncomingQueue>,
    ) -> Result<(), Box<dyn std::error::Error>> {
        loop {
            tokio::select! {
                result = listener.accept() => {
                    let (socket, client_addr) = result?;

                    if let Err(e) = socket.set_nodelay(true) {
                        debug!("Failed to set TCP_NODELAY for {}: {}", client_addr, e);
                    }

                    debug!("New connection from {}", client_addr);
                    match socket.into_std() {
                        Ok(stream) => park_tx.push(Incoming::Raw { stream }),
                        Err(e) => debug!("Failed to convert socket for {}: {}", client_addr, e),
                    }
                }
                _ = shutdown_token.cancelled() => {
                    info!("Shutdown signal received in accept loop");
                    break;
                }
            }
        }
        Ok(())
    }

    /// Wasm accept loop: accept from the non-blocking std listener and,
    /// when none is pending, wait for the reactor in `crate::wasm_stream`
    /// to report the listener readable (no fixed-interval polling).
    #[cfg(target_family = "wasm")]
    async fn accept_loop(
        &self,
        listener: &std::net::TcpListener,
        shutdown_token: CancellationToken,
        park_tx: Arc<IncomingQueue>,
    ) -> Result<(), Box<dyn std::error::Error>> {
        use std::os::fd::AsRawFd;
        let listener_fd = listener.as_raw_fd();
        loop {
            if shutdown_token.is_cancelled() {
                info!("Shutdown signal received in accept loop");
                break;
            }
            match listener.accept() {
                Ok((socket, client_addr)) => {
                    crate::wasm_stream::note_progress();
                    if let Err(e) = socket.set_nodelay(true) {
                        debug!("Failed to set TCP_NODELAY for {}: {}", client_addr, e);
                    }
                    let _ = socket.set_nonblocking(true);
                    debug!("New connection from {}", client_addr);
                    park_tx.push(Incoming::Raw { stream: socket });
                }
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                    // Watch cancellation here as well as in the caller's
                    // `select!`, so the loop never depends on a listener
                    // wake to observe shutdown.
                    tokio::select! {
                        _ = crate::wasm_stream::readable(listener_fd) => {}
                        _ = shutdown_token.cancelled() => {}
                    }
                }
                Err(e) => return Err(Box::new(e)),
            }
        }
        Ok(())
    }
}

impl Default for Broker {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_broker_new() {
        let _broker = Broker::new();
    }

    #[test]
    fn test_broker_default() {
        let _broker = Broker::default();
    }

    #[test]
    fn test_broker_with_storage() {
        let storage = Arc::new(crate::storage::RetainedMemoryStorage::new());
        let _broker = Broker::with_storage(storage);
    }

    #[test]
    fn test_broker_with_auth_and_storage() {
        let auth_manager = crate::auth::AuthManager::new();
        let storage = Arc::new(crate::storage::RetainedMemoryStorage::new());
        let _broker = Broker::with_auth_and_storage(auth_manager, storage);
    }
}
