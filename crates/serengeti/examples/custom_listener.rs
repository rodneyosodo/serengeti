//! Lower-level embedding using [`Broker::bind`] and [`Broker::serve`].
//!
//! Run with:
//!
//! ```bash
//! cargo run --example custom_listener
//! ```
//!
//! This demonstrates controlling the Tokio runtime and listener yourself,
//! learning the bound address before serving, and shutting down gracefully
//! with a cancellation token. Most applications should prefer
//! [`EmbeddedBroker::start_default`](serengeti::embedded::EmbeddedBroker::start_default).

use serengeti::broker::Broker;
use serengeti::storage::RetainedMemoryStorage;
use std::sync::Arc;
use std::time::Duration;
use tokio_util::sync::CancellationToken;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let broker = Broker::with_storage(Arc::new(RetainedMemoryStorage::new()));
    let bound = broker.bind("127.0.0.1:0", 524_288, 1024)?;
    let addr = bound.local_addr();
    println!("MQTT broker listening on {addr}");

    let shutdown = CancellationToken::new();
    let stop_task = {
        let token = shutdown.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_secs(1)).await;
            println!("Stopping broker...");
            token.cancel();
        })
    };

    broker
        .serve(
            bound, 524_288,    // socket buffer size
            10_485_760, // max read buffer size
            1_048_576,  // max retained-delivery buffer size
            100,        // max packet errors
            5,          // send timeout (seconds)
            shutdown,
        )
        .await?;
    stop_task.await?;
    println!("Broker stopped");
    Ok(())
}
