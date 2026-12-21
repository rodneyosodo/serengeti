use serengeti::auth::AuthManager;
use serengeti::broker::Broker;
use serengeti::config::Config;
#[cfg(not(target_family = "wasm"))]
use serengeti::storage::RedbStorage;
use serengeti::storage::RetainedMemoryStorage;

use conf::Conf;
#[cfg(not(target_family = "wasm"))]
use std::path::PathBuf;
use std::sync::Arc;
use tokio_util::sync::CancellationToken;
use tracing::info;

/// Worker threads for the native runtime. An explicit setting wins;
/// otherwise use half the CPUs this process may run on (at least one).
/// `available_parallelism` honours CPU affinity and cgroup CPU quotas, so
/// a container limited to 1 CPU gets 1 worker. One worker per CPU (Tokio's
/// default) measured 2-4x more CPU per delivered message from idle workers
/// waking, searching and parking, without being faster under fan-out.
#[cfg(not(target_family = "wasm"))]
fn worker_threads(configured: usize) -> usize {
    if configured > 0 {
        return configured;
    }
    std::thread::available_parallelism()
        .map(|cpus| (cpus.get() / 2).max(1))
        .unwrap_or(1)
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let config = Config::parse();

    // Native builds run the multi-threaded runtime with the full
    // driver set. Wasm guests are single-threaded and Tokio's I/O
    // driver does not exist there, so use a current-thread runtime
    // with only the time driver (socket readiness is busy-polled by
    // `crate::wasm_stream`'s ticker task).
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
    let runtime = runtime_builder.build()?;

    runtime.block_on(async move {
        if config.self_test {
            return serengeti::selftest::run_self_test().await;
        }

        let builder = tracing_subscriber::fmt().with_target(false);

        if config.log_format.to_lowercase() == "json" {
            builder.json().with_max_level(config.log_level()).init();
        } else {
            builder.with_max_level(config.log_level()).init();
        }

        // The Wasm socket-readiness ticker is started by
        // `Broker::run` itself (see crates/serengeti/src/wasm_stream.rs), so library
        // embedders get serviced sockets too, not just this CLI.
        let address = format!("{}:{}", config.host, config.port);

        let storage: Arc<dyn serengeti::storage::RetainedStorage + Send + Sync> =
            match config.storage.to_lowercase().as_str() {
                #[cfg(not(target_family = "wasm"))]
                "redb" => {
                    let path = PathBuf::from(&config.storage_path);
                    info!("Initializing Redb storage at {:?}", path);
                    Arc::new(RedbStorage::new(path)?)
                }
                _ => {
                    #[cfg(target_family = "wasm")]
                    if config.storage.eq_ignore_ascii_case("redb") {
                        info!(
                            "Redb storage is not available on WebAssembly; \
                             falling back to in-memory storage"
                        );
                    }
                    info!("Initializing in-memory storage");
                    Arc::new(RetainedMemoryStorage::new())
                }
            };

        let broker = if config.enable_auth {
            info!("Loading auth configuration from {}", config.auth_file);
            let auth_manager = AuthManager::from_file(&config.auth_file)?;
            info!("Authentication enabled");
            Broker::with_auth_and_storage(auth_manager, storage)
        } else {
            info!("Authentication disabled");
            Broker::with_storage(storage)
        };

        let shutdown_token = CancellationToken::new();
        let shutdown_token_clone = shutdown_token.clone();

        // Signal handling does not exist in a Wasm sandbox: the host
        // stops the guest by cancelling it, and the broker simply
        // never starts (or stops-starting) sessions. Native builds
        // keep the graceful SIGINT/SIGTERM path.
        #[cfg(not(target_family = "wasm"))]
        tokio::spawn(async move {
            let ctrl_c = async {
                tokio::signal::ctrl_c()
                    .await
                    .expect("failed to install Ctrl+C handler");
            };

            #[cfg(unix)]
            let terminate = async {
                tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
                    .expect("failed to install SIGTERM handler")
                    .recv()
                    .await;
            };

            #[cfg(not(unix))]
            let terminate = std::future::pending::<()>();

            tokio::select! {
                _ = ctrl_c => {
                    info!("Received SIGINT (Ctrl+C), initiating graceful shutdown...");
                },
                _ = terminate => {
                    info!("Received SIGTERM, initiating graceful shutdown...");
                },
            }

            shutdown_token_clone.cancel();
        });
        #[cfg(target_family = "wasm")]
        let _ = &shutdown_token_clone;

        broker
            .run(
                &address,
                config.buffer_size,
                config.socket_backlog,
                config.max_read_buffer_size,
                config.max_retained_buffer_size,
                config.max_packet_errors,
                config.message_send_timeout,
                shutdown_token,
            )
            .await?;

        info!("Broker shut down gracefully");
        Ok(())
    })
}
