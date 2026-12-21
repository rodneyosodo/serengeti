//! Minimal embedded-broker example.
//!
//! Run with:
//!
//! ```bash
//! cargo run --example embed
//! ```
//!
//! Then connect any MQTT 3.1.1 or 5.0 client to the printed address and press
//! Enter to stop the broker.

use serengeti::embedded::EmbeddedBroker;
use std::io;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut broker = EmbeddedBroker::start_default()?;
    println!("MQTT broker listening on {}", broker.local_addr());
    println!("Press Enter to stop...");

    let mut line = String::new();
    io::stdin().read_line(&mut line)?;

    broker.shutdown()?;
    println!("Broker stopped");
    Ok(())
}
