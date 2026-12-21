//! In-process embedding API.
//!
//! [`EmbeddedBroker`] owns a dedicated Tokio runtime thread and a bound
//! MQTT listener, without installing signal handlers or reading CLI
//! arguments. It is the Rust API behind the C ABI (`serengeti-ffi`) and
//! the language SDKs in `sdks/`.
//!
//! ```no_run
//! use serengeti::{EmbeddedBroker, EmbeddedConfig};
//!
//! let mut broker = EmbeddedBroker::start(EmbeddedConfig {
//!     host: "127.0.0.1".into(),
//!     port: 0, // OS-assigned port
//!     ..Default::default()
//! })
//! .expect("start embedded broker");
//! println!("MQTT on {}", broker.local_addr());
//! // connect an MQTT client to broker.local_addr(), then:
//! broker.shutdown().expect("shutdown");
//! ```
//!
//! For authentication, persistent retained storage, or a fixed port:
//!
//! ```no_run
//! use serengeti::{EmbeddedBroker, EmbeddedConfig};
//!
//! # fn main() -> Result<(), Box<dyn std::error::Error>> {
//! let mut broker = EmbeddedBroker::start(EmbeddedConfig {
//!     port: 1883,
//!     auth_file: Some("auth.json".into()),
//!     storage_path: Some("retained.redb".into()),
//!     worker_threads: 2,
//!     ..Default::default()
//! })?;
//! println!("MQTT on {}", broker.local_addr());
//! broker.shutdown()?;
//! # Ok(())
//! # }
//! ```

use crate::auth::AuthManager;
use crate::broker::Broker;
#[cfg(not(target_family = "wasm"))]
use crate::storage::RedbStorage;
use crate::storage::{RetainedMemoryStorage, RetainedStorage};
use serde::{Deserialize, Serialize};
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::mpsc;
use std::thread::JoinHandle;
use tokio_util::sync::CancellationToken;

/// Configuration for an embedded broker.
///
/// Fields can also be supplied as JSON to the C ABI (snake_case names).
/// Missing fields take the values from [`Default`].
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct EmbeddedConfig {
    /// Interface to listen on. Defaults to `127.0.0.1` so an embedded
    /// broker is not exposed to the network unless asked.
    pub host: String,
    /// TCP port. `0` asks the OS for a free port; read the real port from
    /// [`EmbeddedBroker::port`] / [`EmbeddedBroker::local_addr`].
    pub port: u16,
    /// Socket send/receive buffer size in bytes.
    pub buffer_size: usize,
    /// TCP listen backlog.
    pub socket_backlog: isize,
    /// Maximum bytes buffered for an incoming client packet.
    pub max_read_buffer_size: usize,
    /// Maximum cumulative encoded retained-delivery buffer size for a client.
    pub max_retained_buffer_size: usize,
    /// Maximum packet errors tolerated before disconnecting a client.
    pub max_packet_errors: usize,
    /// Timeout in seconds when sending to a slow subscriber queue.
    pub message_send_timeout: usize,
    /// Tokio worker threads for the broker runtime; 0 picks half the
    /// CPUs available to the process (minimum 1).
    pub worker_threads: usize,
    /// Optional path to a Serengeti auth JSON file. `None` disables auth.
    pub auth_file: Option<String>,
    /// Optional Redb file path for persistent retained messages. `None`
    /// keeps retained messages in memory. Ignored on WebAssembly, where
    /// only in-memory storage is available.
    pub storage_path: Option<String>,
}

impl Default for EmbeddedConfig {
    fn default() -> Self {
        Self {
            host: "127.0.0.1".to_string(),
            port: 0,
            buffer_size: 524_288,
            socket_backlog: 1024,
            max_read_buffer_size: 10_485_760,
            max_retained_buffer_size: 1_048_576,
            max_packet_errors: 100,
            message_send_timeout: 5,
            worker_threads: 0,
            auth_file: None,
            storage_path: None,
        }
    }
}

/// Errors from starting or stopping an embedded broker.
#[derive(Debug, thiserror::Error)]
pub enum EmbeddedError {
    /// Invalid configuration or a failure to load the auth file/storage.
    #[error("invalid configuration: {0}")]
    InvalidConfig(String),
    /// The runtime thread could not start or bind the listener.
    #[error("failed to start broker: {0}")]
    StartFailed(String),
    /// The broker returned an error while serving or shutting down.
    #[error("broker error: {0}")]
    Broker(String),
}

/// A running MQTT broker embedded in the current process.
///
/// Dropping the value performs a graceful shutdown. Call [`shutdown`] to
/// observe shutdown errors.
///
/// [`shutdown`]: EmbeddedBroker::shutdown
pub struct EmbeddedBroker {
    addr: SocketAddr,
    host: String,
    shutdown: CancellationToken,
    thread: Option<JoinHandle<Result<(), String>>>,
}

impl EmbeddedBroker {
    /// Start a broker with defaults: loopback `127.0.0.1`, an OS-assigned free
    /// port, in-memory retained storage, and authentication disabled.
    ///
    /// Read the actual endpoint from [`local_addr`](EmbeddedBroker::local_addr)
    /// (or [`port`](EmbeddedBroker::port)).
    pub fn start_default() -> Result<Self, EmbeddedError> {
        Self::start(EmbeddedConfig::default())
    }

    /// Build the broker state, bind the listener, and start serving on a
    /// background runtime thread. Returns once the listener is accepting.
    pub fn start(config: EmbeddedConfig) -> Result<Self, EmbeddedError> {
        let auth_manager = match config.auth_file.as_deref() {
            Some(path) if !path.trim().is_empty() => Some(
                AuthManager::from_file(path)
                    .map_err(|e| EmbeddedError::InvalidConfig(e.to_string()))?,
            ),
            _ => None,
        };

        let storage: Arc<dyn RetainedStorage + Send + Sync> = match config.storage_path.as_deref() {
            #[cfg(not(target_family = "wasm"))]
            Some(path) if !path.trim().is_empty() => Arc::new(
                RedbStorage::new(path).map_err(|e| EmbeddedError::InvalidConfig(e.to_string()))?,
            ),
            _ => Arc::new(RetainedMemoryStorage::new()),
        };

        let broker = match auth_manager {
            Some(auth) => Broker::with_auth_and_storage(auth, storage),
            None => Broker::with_storage(storage),
        };

        let host = config.host.clone();
        let bind_addr = format_host_port(&host, config.port);
        let shutdown = CancellationToken::new();
        let shutdown_thread = shutdown.clone();
        let (ready_tx, ready_rx) = mpsc::sync_channel::<Result<SocketAddr, String>>(1);

        let thread = std::thread::Builder::new()
            .name("serengeti-broker".to_string())
            .spawn(move || -> Result<(), String> {
                #[allow(unused_mut)]
                let mut runtime_builder = {
                    #[cfg(not(target_family = "wasm"))]
                    {
                        let mut builder = tokio::runtime::Builder::new_multi_thread();
                        builder.enable_all();
                        builder.worker_threads(worker_threads(config.worker_threads));
                        builder
                    }
                    #[cfg(target_family = "wasm")]
                    {
                        let mut builder = tokio::runtime::Builder::new_current_thread();
                        builder.enable_time();
                        builder
                    }
                };
                let runtime = match runtime_builder.build() {
                    Ok(runtime) => runtime,
                    Err(e) => {
                        let message = format!("failed to build runtime: {e}");
                        let _ = ready_tx.send(Err(message.clone()));
                        return Err(message);
                    }
                };

                runtime.block_on(async move {
                    let bound =
                        match broker.bind(&bind_addr, config.buffer_size, config.socket_backlog) {
                            Ok(bound) => bound,
                            Err(e) => {
                                let message = format!("failed to bind {bind_addr}: {e}");
                                let _ = ready_tx.send(Err(message.clone()));
                                return Err(message);
                            }
                        };
                    let local_addr = bound.local_addr();
                    if ready_tx.send(Ok(local_addr)).is_err() {
                        return Ok(());
                    }
                    broker
                        .serve(
                            bound,
                            config.buffer_size,
                            config.max_read_buffer_size,
                            config.max_retained_buffer_size,
                            config.max_packet_errors,
                            config.message_send_timeout,
                            shutdown_thread,
                        )
                        .await
                        .map_err(|e| e.to_string())
                })
            })
            .map_err(|e| {
                EmbeddedError::StartFailed(format!("failed to spawn broker thread: {e}"))
            })?;

        let addr = match ready_rx.recv() {
            Ok(Ok(addr)) => addr,
            Ok(Err(message)) => {
                let _ = thread.join();
                return Err(EmbeddedError::StartFailed(message));
            }
            Err(_) => {
                let _ = thread.join();
                return Err(EmbeddedError::StartFailed(
                    "broker thread exited before binding".to_string(),
                ));
            }
        };

        Ok(Self {
            addr,
            host,
            shutdown,
            thread: Some(thread),
        })
    }

    /// The address the listener is bound to (including the assigned port
    /// when the configured port was 0).
    pub fn local_addr(&self) -> SocketAddr {
        self.addr
    }

    /// The configured host string.
    pub fn host(&self) -> &str {
        &self.host
    }

    /// The actual bound TCP port.
    pub fn port(&self) -> u16 {
        self.addr.port()
    }

    /// Gracefully stop the broker and join its runtime thread.
    pub fn shutdown(&mut self) -> Result<(), EmbeddedError> {
        self.shutdown.cancel();
        if let Some(thread) = self.thread.take() {
            match thread.join() {
                Ok(Ok(())) => {}
                Ok(Err(message)) => return Err(EmbeddedError::Broker(message)),
                Err(_) => {
                    return Err(EmbeddedError::Broker("broker thread panicked".to_string()));
                }
            }
        }
        Ok(())
    }
}

impl Drop for EmbeddedBroker {
    fn drop(&mut self) {
        let _ = self.shutdown();
    }
}

fn worker_threads(configured: usize) -> usize {
    if configured > 0 {
        return configured;
    }
    std::thread::available_parallelism()
        .map(|cpus| (cpus.get() / 2).max(1))
        .unwrap_or(1)
}

fn format_host_port(host: &str, port: u16) -> String {
    if host.contains(':') && !host.starts_with('[') {
        format!("[{host}]:{port}")
    } else {
        format!("{host}:{port}")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn embedded_config_defaults_are_loopback_ephemeral() {
        let config = EmbeddedConfig::default();
        assert_eq!(config.host, "127.0.0.1");
        assert_eq!(config.port, 0);
    }

    #[test]
    fn embedded_config_json_accepts_partial_fields() {
        let config: EmbeddedConfig = serde_json::from_str(r#"{"port":1884}"#).unwrap();
        assert_eq!(config.host, "127.0.0.1");
        assert_eq!(config.port, 1884);
        assert_eq!(config.max_read_buffer_size, 10_485_760);
    }

    #[test]
    fn embedded_config_json_rejects_unknown_fields() {
        let result = serde_json::from_str::<EmbeddedConfig>(r#"{"prot":1884}"#);
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn bound_broker_reports_os_assigned_port() {
        let broker = Broker::new();
        let bound = broker.bind("127.0.0.1:0", 65_536, 64).unwrap();
        let addr = bound.local_addr();
        assert_ne!(addr.port(), 0);
        assert!(tokio::net::TcpStream::connect(addr).await.is_ok());
    }

    #[test]
    fn embedded_broker_starts_with_defaults() {
        let mut broker = EmbeddedBroker::start_default().unwrap();
        assert_eq!(broker.host(), "127.0.0.1");
        assert_ne!(broker.port(), 0);
        assert_eq!(broker.local_addr().ip().to_string(), "127.0.0.1");
        broker.shutdown().unwrap();
    }

    #[tokio::test]
    async fn embedded_broker_starts_and_stops() {
        let mut broker = EmbeddedBroker::start(EmbeddedConfig {
            port: 0,
            worker_threads: 1,
            ..Default::default()
        })
        .unwrap();
        let addr = broker.local_addr();
        assert_ne!(addr.port(), 0);
        assert!(tokio::net::TcpStream::connect(addr).await.is_ok());
        broker.shutdown().unwrap();
        assert!(tokio::net::TcpStream::connect(addr).await.is_err());
    }

    #[test]
    fn embedded_broker_accepts_auth_and_redb_storage() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("retained.redb");
        let mut broker = EmbeddedBroker::start(EmbeddedConfig {
            auth_file: Some("example-auth.json".to_string()),
            storage_path: Some(db_path.to_string_lossy().into_owned()),
            worker_threads: 1,
            ..Default::default()
        })
        .unwrap();
        assert!(db_path.exists(), "redb storage file should be created");
        broker.shutdown().unwrap();
    }

    #[test]
    fn format_host_port_brackets_ipv6() {
        assert_eq!(format_host_port("127.0.0.1", 1883), "127.0.0.1:1883");
        assert_eq!(format_host_port("::1", 1883), "[::1]:1883");
        assert_eq!(format_host_port("[::1]", 1883), "[::1]:1883");
    }
}
