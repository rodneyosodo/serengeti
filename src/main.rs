mod auth;
mod broker;
mod config;
mod error;
mod protocol;
mod storage;
mod utils;

use auth::AuthManager;
use conf::Conf;
use config::Config;
use std::path::PathBuf;
use tokio_util::sync::CancellationToken;
use tracing::info;

use crate::broker::Broker;
use crate::storage::{RedbStorage, RetainedMemoryStorage};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let config = Config::parse();

    let builder = tracing_subscriber::fmt().with_target(false);

    if config.log_format.to_lowercase() == "json" {
        builder.json().with_max_level(config.log_level()).init();
    } else {
        builder.with_max_level(config.log_level()).init();
    }

    let address = format!("{}:{}", config.host, config.port);

    let storage: Box<dyn crate::storage::RetainedStorage + Send + Sync> =
        match config.storage.to_lowercase().as_str() {
            "redb" => {
                let path = PathBuf::from(&config.storage_path);
                info!("Initializing Redb storage at {:?}", path);
                Box::new(RedbStorage::new(path)?)
            }
            _ => {
                info!("Initializing in-memory storage");
                Box::new(RetainedMemoryStorage::new())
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
}
