# Serengeti

High-performance MQTT 3.1.1 and 5.0 broker built in Rust.

## Features

- Full MQTT 3.1.1 and MQTT 5.0 support on one listener (QoS 0/1/2, wildcards, retained messages)
- MQTT 5.0 properties and reason codes, topic aliases, session expiry with offline queueing, shared subscriptions, subscription options, message expiry, and Will Delay
- Username/password authentication with PBKDF2 hashing
- ACL-based topic authorization
- In-memory and Redb persistent storage backends
- Event-driven async architecture with Tokio

## Quick Start

```bash
cargo run --release
```

```bash
mosquitto_sub -h localhost -t "test/topic" -v
mosquitto_pub -h localhost -t "test/topic" -m "Hello"

# MQTT 5.0 clients are negotiated per connection
mosquitto_sub -h localhost -V mqttv5 -t "test/topic" -v
mosquitto_pub -h localhost -V mqttv5 -t "test/topic" -m "Hello" -q 1
```

## Configuration

```bash
cargo run --release -- --enable-auth --auth-file example-auth.json --storage redb --port 1883
```

Full documentation at [docs](./docs).

## WebAssembly

Serengeti also builds for `wasm32-wasip2` (and `wasm32-wasip1`) and runs as a full MQTT broker under [Wasmtime](https://github.com/bytecodealliance/wasmtime) with inherited networking:

```bash
rustup target add wasm32-wasip2
cargo build --release --target wasm32-wasip2
wasmtime run -S inherit-network -S tcp \
  target/wasm32-wasip2/release/serengeti.wasm --host 127.0.0.1 --port 1883
```

Verify any build without network permission with `--self-test`, and run the end-to-end Wasm smoke test (live MQTT traffic under Wasmtime, plus wasip1/Wasmer self-tests when available) with `tests/wasm-smoke.sh`. In-memory storage only on Wasm; see [docs/content/docs/wasm.mdx](./docs/content/docs/wasm.mdx) for Wasmer status, limitations, and benchmarks (`benchmark/wasm-compare.sh`).

## Development

```bash
cargo test                    # Run tests
cargo run -- --log-level debug  # Dev mode
```

Shell completions and a man page are generated from the CLI definition:

```bash
cargo run --example generate-completions -- completions
cargo run --example generate-man-page -- man/serengeti.1
```

## Benchmarks

Serengeti is benchmarked with [`benchmark/compare.sh`](./benchmark/compare.sh) and the dependency-free MQTT 3.1.1 load generator in [`examples/loadgen.rs`](./examples/loadgen.rs). Every broker runs in a Docker container on the same 16-vCPU AMD Ryzen 7 5700U host, with an in-memory backend and authentication disabled. Throughput is QoS 0 fan-out with 64-byte payloads and 50,000 published messages per run (median of 3 runs). Memory is the broker process `VmRSS`: idle is measured after 1,000 connected clients, and retained memory is the RSS increase after storing 20,000 retained messages. The `KiB/conn` column is the increase in `VmRSS` over the pre-connection baseline divided by the 1,000 connections — not total idle RSS divided by connections — and the retained column is measured against a baseline taken after clearing any `bench/retained/*` messages left by a previous run.

| Broker    |  1 pub → 10 sub |  4 pub → 10 sub | Connections/s | Idle RSS @ 1k conns | KiB/conn | Retained RSS delta @ 20k |
| --------- | --------------: | --------------: | ------------: | ------------------: | -------: | -----------------------: |
| Serengeti | 1,758,172 msg/s | 2,668,575 msg/s |        10,326 |            2.25 MiB |     0.22 |                 7.03 MiB |
| Rumqttd   | 1,327,155 msg/s | 1,248,725 msg/s |           479 |           65.79 MiB |    61.63 |                13.82 MiB |
| Mosquitto |   266,685 msg/s |   278,320 msg/s |        18,445 |            4.92 MiB |     0.87 |                 8.16 MiB |
| VerneMQ   |   499,476 msg/s |    16,157 msg/s |         4,802 |          128.54 MiB |    21.46 |                41.11 MiB |
| FluxMQ    |   115,110 msg/s |   264,255 msg/s |        17,451 |           45.63 MiB |    12.33 |                40.20 MiB |
| NanoMQ    |    87,873 msg/s |   118,373 msg/s |         8,413 |           14.90 MiB |    10.25 |                 7.18 MiB |
| HiveMQ    |    16,602 msg/s |     4,614 msg/s |         5,757 |          455.44 MiB |   165.85 |                10.19 MiB |

VerneMQ and HiveMQ dropped messages during the four-publisher run, so their four-publisher rates include the 30-second delivery timeout.

What the numbers show:

Run the comparison yourself against any set of running brokers:

```bash
cargo build --release --example loadgen
MESSAGES=50000 ./benchmark/compare.sh serengeti:5100 mosquitto:5104
```

See [`benchmark/README.md`](./benchmark/README.md) for container targets and tunables.

## License

Apache 2.0
