//! # Serengeti
//!
//! A high-performance, embeddable MQTT 3.1.1 and 5.0 broker written in Rust.
//!
//! The `serengeti` crate provides both:
//!
//! - a **library** for embedding a full MQTT broker inside a Rust process
//!   (single listener, QoS 0/1/2, retained messages, wildcards, shared
//!   subscriptions, MQTT 5.0 properties/sessions, username/password auth and
//!   ACLs, in-memory or Redb-backed retained storage), and
//! - the **`serengeti` CLI binary** (`cargo install serengeti`).
//!
//! ## Quick start
//!
//! Basic dependency line in `Cargo.toml`:
//!
//! ```toml
//! [dependencies]
//! serengeti = "0.7"
//! ```
//!
//! Or run `cargo add serengeti`.
//!
//! [`EmbeddedBroker`] starts the broker on a background runtime thread inside
//! your process and reports its bound address, so you never need to launch a
//! separate server:
//!
//! ```no_run
//! use serengeti::EmbeddedBroker;
//!
//! # fn main() -> Result<(), Box<dyn std::error::Error>> {
//! let mut broker = EmbeddedBroker::start_default()?;
//! println!("MQTT broker listening on {}", broker.local_addr());
//! // Connect any MQTT 3.1.1/5.0 client library to broker.local_addr().
//! broker.shutdown()?;
//! # Ok(())
//! # }
//! ```
//!
//! Use [`EmbeddedConfig`] to choose a fixed port, bind on another interface,
//! enable an auth/ACL file, or persist retained messages in Redb:
//!
//! ```no_run
//! use serengeti::{EmbeddedBroker, EmbeddedConfig};
//!
//! # fn main() -> Result<(), Box<dyn std::error::Error>> {
//! let mut broker = EmbeddedBroker::start(EmbeddedConfig {
//!     host: "127.0.0.1".into(),
//!     port: 1883,
//!     auth_file: Some("auth.json".into()),
//!     storage_path: Some("retained.redb".into()),
//!     ..Default::default()
//! })?;
//! println!("MQTT broker listening on {}", broker.local_addr());
//! broker.shutdown()?;
//! # Ok(())
//! # }
//! ```
//!
//! [`EmbeddedBroker`] is the convenience API. For custom runtimes or listeners,
//! see [`Broker::bind`](broker::Broker::bind) and
//! [`Broker::serve`](broker::Broker::serve).
//!
//! ## Configuration
//!
//! [`EmbeddedConfig`] defaults:
//!
//! | Field | Default | Description |
//! | --- | --- | --- |
//! | `host` | `"127.0.0.1"` | Bind address; `"0.0.0.0"` exposes on the network |
//! | `port` | `0` | TCP port; `0` asks the OS for a free port |
//! | `auth_file` | `None` | Auth/ACL JSON file |
//! | `storage_path` | `None` (memory) | Redb path for persistent retained messages |
//! | `buffer_size` | `524288` | Socket buffer size |
//! | `socket_backlog` | `1024` | TCP listen backlog |
//! | `max_read_buffer_size` | `10485760` | Max client read buffer |
//! | `max_retained_buffer_size` | `1048576` | Max cumulative retained-delivery buffer |
//! | `max_packet_errors` | `100` | Packet errors before disconnect |
//! | `message_send_timeout` | `5` | QoS 1/2 send timeout in seconds |
//! | `worker_threads` | `0` | Tokio workers; `0` = half available CPUs (min 1) |
//!
//! ## Examples
//!
//! Run the bundled examples from a repository checkout:
//!
//! ```bash
//! cargo run --example embed           # start/stop an embedded broker
//! cargo run --example embed_pubsub    # publish/subscribe with rumqttc
//! cargo run --example embed_config    # auth file + Redb retained storage
//! cargo run --example custom_listener # Broker::bind / Broker::serve
//! ```
//!
//! ## Modules
//!
//! - [`embedded`]: in-process broker lifecycle and configuration.
//! - [`broker`]: lower-level listener/deployment, routing, sessions and state.
//! - [`protocol`]: MQTT 3.1.1 / 5.0 packet codec, properties and validation.
//! - [`storage`]: [`RetainedStorage`](storage::RetainedStorage) trait, memory and
//!   Redb implementations.
//! - [`auth`]: username/password authentication and ACL authorization.
//! - [`config`]: CLI configuration model.
//! - [`error`]: error types.
//!
//! ## WebAssembly
//!
//! On `wasm32-wasip2`/`wasm32-wasip1` the crate builds with the same protocol
//! and broker core using a single-threaded runtime and WASI sockets; storage
//! is in-memory and signals are controlled by the host runtime.
//!
//! ## Command line
//!
//! Install and run the broker server:
//!
//! ```bash
//! cargo install serengeti
//! serengeti --host 127.0.0.1 --port 1883
//! ```
//!
//! From a repository checkout, run `cargo run --release -p serengeti`.
//!
//! ## License
//!
//! Apache-2.0.

//! README examples:
//! - `cargo run --example embed`
//! - `cargo run --example embed_pubsub`
//! - `cargo run --example embed_config`
//! - `cargo run --example custom_listener`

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
