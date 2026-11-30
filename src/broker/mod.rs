use crate::auth::AuthManager;
use crate::storage::RetainedStorage;

pub mod router;
mod session;
pub mod state;
pub mod trie;

pub use session::Session;
pub use state::BrokerState;

use socket2::{Domain, Protocol, Socket, Type};
use std::sync::Arc;
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;
use tracing::{debug, error, info};

#[derive(Clone)]
pub struct Broker {
    state: BrokerState,
    auth_manager: AuthManager,
}

impl Broker {
    pub fn new() -> Self {
        Self {
            state: BrokerState::new(),
            auth_manager: AuthManager::new(),
        }
    }

    pub fn with_storage(storage: Arc<dyn RetainedStorage + Send + Sync>) -> Self {
        Self {
            state: BrokerState::with_storage(storage),
            auth_manager: AuthManager::new(),
        }
    }

    pub fn with_auth_and_storage(
        auth_manager: AuthManager,
        storage: Arc<dyn RetainedStorage + Send + Sync>,
    ) -> Self {
        Self {
            state: BrokerState::with_storage(storage),
            auth_manager,
        }
    }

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
        let addr: std::net::SocketAddr = addr.parse()?;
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

        let listener = TcpListener::from_std(socket.into())?;
        info!("MQTT Broker listening on {}", addr);

        let task_tracker = TaskTracker::new();

        tokio::select! {
            result = self.accept_loop(&listener,
                buffer_size, max_read_buffer_size, max_retained_buffer_size, max_packet_errors, message_send_timeout,
                &task_tracker, shutdown_token.clone()) => {
                result?;
            }
            _ = shutdown_token.cancelled() => {
                info!("Shutdown signal received, stopping accept loop");
            }
        }

        task_tracker.close();

        info!("Waiting for all active sessions to complete...");
        task_tracker.wait().await;

        info!("All sessions completed");
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    async fn accept_loop(
        &self,
        listener: &TcpListener,
        buffer_size: usize,
        max_read_buffer_size: usize,
        max_retained_buffer_size: usize,
        max_packet_errors: usize,
        message_send_timeout: usize,
        task_tracker: &TaskTracker,
        shutdown_token: CancellationToken,
    ) -> Result<(), Box<dyn std::error::Error>> {
        loop {
            tokio::select! {
                result = listener.accept() => {
                    let (socket, client_addr) = result?;

                    if let Err(e) = socket.set_nodelay(true) {
                        debug!("Failed to set TCP_NODELAY for {}: {}", client_addr, e);
                    }

                    debug!("New connection from {}", client_addr);

                    let state = self.state.clone();
                    let auth_manager = self.auth_manager.clone();
                    let session_token = shutdown_token.clone();

                    task_tracker.spawn(async move {
                        let session = Session::new(socket, state,
                            buffer_size, max_read_buffer_size, max_retained_buffer_size, max_packet_errors, message_send_timeout,
                            auth_manager, session_token);
                        if let Err(e) = session.run().await {
                            error!("Session error from {}: {}", client_addr, e);
                        }
                        debug!("Session from {} terminated", client_addr);
                    });
                }
                _ = shutdown_token.cancelled() => {
                    info!("Shutdown signal received in accept loop");
                    break;
                }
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
