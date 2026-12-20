//! # Serengeti
//!
//! A high-performance, embeddable MQTT 3.1.1 and 5.0 broker written in Rust.
//!
//! The `serengeti` crate provides both a library for embedding the broker in a
//! Rust application and the `serengeti` command-line server binary.
//!
//! ## Embedding the broker
//!
//! [`EmbeddedBroker`] starts an MQTT broker on a
//! background runtime thread inside your process and reports the bound address,
//! so you can connect any MQTT client library to it without running a separate
//! server:
//!
//! ```no_run
//! use serengeti::embedded::EmbeddedBroker;
//!
//! # fn main() -> Result<(), Box<dyn std::error::Error>> {
//! let mut broker = EmbeddedBroker::start_default()?;
//! println!("MQTT broker listening on {}", broker.local_addr());
//! // Connect any MQTT 3.1.1/5.0 client to broker.local_addr().
//! broker.shutdown()?;
//! # Ok(())
//! # }
//! ```
//!
//! Use [`EmbeddedConfig`] to choose a fixed port, an
//! auth file, or Redb-backed retained storage:
//!
//! ```no_run
//! use serengeti::embedded::{EmbeddedBroker, EmbeddedConfig};
//!
//! # fn main() -> Result<(), Box<dyn std::error::Error>> {
//! let mut broker = EmbeddedBroker::start(EmbeddedConfig {
//!     port: 1883,
//!     ..Default::default()
//! })?;
//! println!("MQTT broker listening on {}", broker.local_addr());
//! broker.shutdown()?;
//! # Ok(())
//! # }
//! ```
//!
//! Lower-level building blocks are available in [`broker`], [`protocol`],
//! [`storage`], and [`auth`], and [`Broker::bind`](broker::Broker::bind) /
//! [`Broker::serve`](broker::Broker::serve) let you supply your own runtime and
//! listener.
//!
//! ## Command line
//!
//! Install the server with `cargo install serengeti` and run `serengeti`.

pub mod auth;
pub mod broker;
pub mod config;
#[cfg(not(target_family = "wasm"))]
pub mod embedded;
pub mod error;
pub mod protocol;
pub mod selftest;
pub mod storage;
pub mod utils;
#[cfg(target_family = "wasm")]
pub mod wasm_stream;

#[cfg(not(target_family = "wasm"))]
pub use embedded::{EmbeddedBroker, EmbeddedConfig, EmbeddedError};
