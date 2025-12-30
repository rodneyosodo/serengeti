# Serengeti

High-performance MQTT 3.1.1 broker built in Rust.

## Features

- Full MQTT 3.1.1 support (QoS 0/1/2, wildcards, retained messages)
- Username/password authentication with PBKDF2 hashing
- ACL-based topic authorization
- In-memory and Redb persistent storage backends
- Event-driven async architecture with Tokio

## Quick Start

```bash
cargo build --release
./target/release/serengeti
```

```bash
mosquitto_sub -h localhost -t "test/topic" -v
mosquitto_pub -h localhost -t "test/topic" -m "Hello"
```

## Configuration

```bash
./serengeti --enable-auth --storage redb --port 1883
```

Full documentation at `serengeti/` or [docs](https://fumadocs.dev).

## Development

```bash
cargo test                    # Run tests
cargo run -- --log-level debug  # Dev mode
```

## License

Apache 2.0
