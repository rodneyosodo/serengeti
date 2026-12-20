//! Configure an embedded broker with authentication and persistent storage.
//!
//! Run from the repository root (or pass an auth file path in `AUTH_FILE`):
//!
//! ```bash
//! cargo run --example embed_config
//! ```

use serengeti::embedded::{EmbeddedBroker, EmbeddedConfig};
use std::env;
use std::time::Duration;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let auth_path = env::var("AUTH_FILE").unwrap_or_else(|_| "example-auth.json".to_string());
    let auth_file = env::current_dir()?.join(&auth_path);
    let storage_path = env::temp_dir().join(format!(
        "serengeti-embed-config-{}.redb",
        std::process::id()
    ));

    let mut broker = EmbeddedBroker::start(EmbeddedConfig {
        host: "127.0.0.1".to_string(),
        port: 0, // OS-assigned free port
        auth_file: auth_file
            .exists()
            .then(|| auth_file.to_string_lossy().into_owned()),
        storage_path: Some(storage_path.to_string_lossy().into_owned()),
        worker_threads: 2,
        ..Default::default()
    })?;

    println!(
        "MQTT broker listening on {} (auth={}, storage={})",
        broker.local_addr(),
        auth_file.exists(),
        storage_path.display()
    );
    println!(
        "Authentication users/ACLs are loaded from {}",
        auth_file.display()
    );
    println!("Retained messages persist in {}", storage_path.display());

    // Keep the example running briefly so it is easy to observe with a client.
    std::thread::sleep(Duration::from_millis(200));

    broker.shutdown()?;
    let _ = std::fs::remove_file(&storage_path);
    println!("Broker stopped");
    Ok(())
}
