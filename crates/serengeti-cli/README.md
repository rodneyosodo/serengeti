# Serengeti CLI

The `serengeti-cli` crate builds the standalone `serengeti` MQTT 3.1.1 / 5.0
broker server.

## Install

```bash
cargo install serengeti-cli
```

Prebuilt binaries are also published in GitHub release archives. For embedding
the broker inside a Rust application, use the `serengeti` library crate
(`cargo add serengeti`).

## Run

```bash
serengeti --host 127.0.0.1 --port 1883
```

From a repository checkout:

```bash
cargo run --release -p serengeti-cli -- --port 1883
```

Examples:

```bash
# Username/password auth + ACLs
serengeti --enable-auth --auth-file example-auth.json --port 1883

# Persistent retained messages with Redb
serengeti --storage redb --storage-path ./broker.redb --port 1883

# In-process self-test without opening a socket
serengeti --self-test
```

Configuration can also be set with `SERENGETI_*` environment variables (for
example `SERENGETI_PORT=1884`). See the main
[README](../../README.md) and [documentation](../../docs/content/docs) for all
flags, storage/auth details, and embedding SDKs.

## Wasm

The CLI crate also builds to the `wasm32-wasip2` broker component:

```bash
rustup target add wasm32-wasip2
cargo build --release -p serengeti-cli --target wasm32-wasip2
wasmtime run -S inherit-network -S tcp \
  target/wasm32-wasip2/release/serengeti.wasm --host 127.0.0.1 --port 1883
```
