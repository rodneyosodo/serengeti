# Serengeti

High-performance MQTT 3.1.1 and 5.0 broker built in Rust.

## Features

- Full MQTT 3.1.1 and MQTT 5.0 support on one listener (QoS 0/1/2, wildcards, retained messages)
- MQTT 5.0 properties and reason codes, topic aliases, session expiry with offline queueing, shared subscriptions, subscription options, message expiry, and Will Delay
- Username/password authentication with PBKDF2 hashing
- ACL-based topic authorization
- In-memory and Redb persistent storage backends
- Event-driven async architecture with Tokio
- Embeddable in-process via Rust or SDKs for Python, Node.js, Java, C#, Go, and C/C++

## Quick Start

Run the CLI from source:

```bash
cargo run --release -p serengeti-cli
```

Or install the CLI from crates.io once published:

```bash
cargo install serengeti-cli
serengeti
```

Test with Mosquitto clients:

```bash
mosquitto_sub -h localhost -t "test/topic" -v
mosquitto_pub -h localhost -t "test/topic" -m "Hello"

# MQTT 5.0 clients are negotiated per connection
mosquitto_sub -h localhost -V mqttv5 -t "test/topic" -v
mosquitto_pub -h localhost -V mqttv5 -t "test/topic" -m "Hello" -q 1
```

## Configuration

```bash
cargo run --release -p serengeti-cli -- --enable-auth --auth-file example-auth.json --storage redb --port 1883
```

Full documentation at [docs](https://github.com/rodneyosodo/serengeti/tree/main/docs/content/docs).

## Embedding

Serengeti can be embedded in-process instead of running as a standalone server.

### Rust

Add the crate and embed the broker in-process:

```bash
cargo add serengeti
```

```rust
use serengeti::embedded::EmbeddedBroker;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut broker = EmbeddedBroker::start_default()?; // 127.0.0.1, free port
    println!("MQTT broker listening on {}", broker.local_addr());
    // Connect any MQTT 3.1.1/5.0 client to broker.local_addr().
    broker.shutdown()?;
    Ok(())
}
```

For fixed ports, auth/ACL files, or persistent retained storage, use `EmbeddedBroker::start(EmbeddedConfig { port: 1883, ..Default::default() })`. See the [embedding guide](https://github.com/rodneyosodo/serengeti/blob/main/docs/content/docs/embedding.mdx) and [docs.rs](https://docs.rs/serengeti) for the full Rust API. The standalone CLI is the `serengeti-cli` crate (`cargo install serengeti-cli`).

Bundled examples:

```bash
cargo run -p serengeti --example embed            # start/stop an embedded broker
cargo run -p serengeti --example embed_pubsub     # publish/subscribe with rumqttc
cargo run -p serengeti --example embed_config     # auth file + Redb retained storage
cargo run -p serengeti --example custom_listener  # Broker::bind / Broker::serve
```

### Other languages

Serengeti also ships a C ABI shared library (`libserengeti.so`, `libserengeti.dylib`, `serengeti.dll`) and SDKs for Python, Node.js, Java, C#, Go, and C/C++:

```bash
cargo build --release -p serengeti-ffi
```

```python
from serengeti import SerengetiBroker

with SerengetiBroker() as broker:     # 127.0.0.1 + OS-assigned port
    print(broker.host, broker.port)    # connect any MQTT client here
```

```js
const { SerengetiBroker } = require("./sdks/node");
const broker = new SerengetiBroker();
// connect any MQTT client to broker.host / broker.port
broker.close();
```

Java 22+, .NET 8, Go 1.22+ (cgo), C/C++, and direct Rust (`EmbeddedBroker`) bindings are included. See [`sdks/README.md`](https://github.com/rodneyosodo/serengeti/blob/main/sdks/README.md) and the [embedding docs](https://github.com/rodneyosodo/serengeti/blob/main/docs/content/docs/embedding.mdx) for quickstarts, options, and `bash sdks/test.sh` / `make sdk-test` verification.

## WebAssembly

Serengeti also builds for `wasm32-wasip2` (and `wasm32-wasip1`) and runs as a full MQTT broker under [Wasmtime](https://github.com/bytecodealliance/wasmtime) with inherited networking:

```bash
rustup target add wasm32-wasip2
cargo build --release -p serengeti-cli --target wasm32-wasip2
wasmtime run -S inherit-network -S tcp \
  target/wasm32-wasip2/release/serengeti.wasm --host 127.0.0.1 --port 1883
```

Verify any build without network permission with `--self-test`, and run the end-to-end Wasm smoke test (live MQTT traffic under Wasmtime, plus wasip1/Wasmer self-tests when available) with `tests/wasm-smoke.sh`. In-memory storage only on Wasm; see [docs/content/docs/wasm.mdx](https://github.com/rodneyosodo/serengeti/blob/main/docs/content/docs/wasm.mdx) for Wasmer status, limitations, and benchmarks (`benchmark/wasm-compare.sh`), and the [Wasm SDK guide](https://github.com/rodneyosodo/serengeti/blob/main/sdks/wasm/README.md) / [embedding docs](https://github.com/rodneyosodo/serengeti/blob/main/docs/content/docs/embedding-wasm.mdx) for embedding it in a Wasm host.

## Development

```bash
cargo test                    # Run tests
cargo run --release -p serengeti-cli -- --log-level debug  # Dev mode
```

Shell completions and a man page are generated from the CLI definition:

```bash
cargo run -p serengeti --example generate-completions -- completions
cargo run -p serengeti --example generate-man-page -- man/serengeti.1
```

## Benchmarks

Serengeti is benchmarked with [`benchmark/compare.sh`](https://github.com/rodneyosodo/serengeti/blob/main/benchmark/compare.sh) and the dependency-free MQTT 3.1.1 load generator in [`crates/serengeti/examples/loadgen.rs`](https://github.com/rodneyosodo/serengeti/blob/main/crates/serengeti/examples/loadgen.rs). Every broker runs in a Docker container on the same 16-vCPU AMD Ryzen 7 5700U host, with an in-memory backend and authentication disabled. Throughput is QoS 0 fan-out with 64-byte payloads and 50,000 published messages per run (median of 3 runs). Memory is the broker process `VmRSS`: idle is measured after 1,000 connected clients, and retained memory is the RSS increase after storing 20,000 retained messages. The `KiB/conn` column is the increase in `VmRSS` over the pre-connection baseline divided by the 1,000 connections — not total idle RSS divided by connections — and the retained column is measured against a baseline taken after clearing any `bench/retained/*` messages left by a previous run.

| Broker                     |  1 pub → 10 sub |  4 pub → 10 sub | Connections/s | Idle RSS @ 1k conns | KiB/conn | Retained RSS delta @ 20k |
| -------------------------- | --------------: | --------------: | ------------: | ------------------: | -------: | -----------------------: |
| Serengeti                  | 1,514,223 msg/s | 2,476,153 msg/s |        23,800 |            2.84 MiB |     0.70 |                 4.70 MiB |
| Serengeti (Wasm, Wasmtime) | 1,266,975 msg/s | 1,264,970 msg/s |        14,426 |           25.13 MiB |     2.28 |                3.13 MiB¹ |
| Rumqttd                    | 1,041,429 msg/s |   895,932 msg/s |           478 |                n/a² |     n/a² |                18.60 MiB |
| Mosquitto 2.1.4            |   363,413 msg/s |   362,793 msg/s |        14,303 |           23.13 MiB |     5.65 |                 9.78 MiB |
| VerneMQ 2.2.1              |   533,542 msg/s |    16,364 msg/s |         7,127 |                n/a² |     n/a² |                38.06 MiB |
| FluxMQ                     |   116,144 msg/s |   285,109 msg/s |        20,814 |           48.62 MiB |    10.04 |                41.88 MiB |
| NanoMQ 0.25.7              |   105,417 msg/s |   159,593 msg/s |         7,782 |           13.89 MiB |     9.50 |                 6.58 MiB |
| HiveMQ CE 2026.6           |    13,980 msg/s |     5,159 msg/s |         5,241 |          475.98 MiB |   185.02 |                4.63 MiB³ |

¹ The Wasm row is the whole `wasmtime` process. WebAssembly linear memory only grows, so heap already grown by the idle-connection test absorbs part of the retained workload.

² The idle-connection load generator failed against Rumqttd and VerneMQ, so their idle memory is not reported.

³ HiveMQ runs on a JVM whose heap is reserved up front, so its RSS delta understates what the messages occupy.

VerneMQ and HiveMQ dropped messages during the four-publisher run, so their four-publisher rates include the 30-second delivery timeout. Rumqttd's newest published image dates from February 2024; FluxMQ is the `ghcr.io/absmach/fluxmq:latest` image from October 2026.

### Embedded SDK benchmarks

The same broker also runs in-process through each language SDK. The numbers below come from `./benchmark/embedded-compare.sh` (native host processes, same load generator, 50,000 published messages per throughput run, median of 3, 1,000 idle connections, 20,000 retained messages). Throughput is essentially that of the native broker; the RSS columns include each language runtime hosting the embedded broker.

| SDK host                    |  1 pub → 10 sub |  4 pub → 10 sub | Connections/s | Idle RSS @ 1k conns | KiB/conn | Retained RSS delta @ 20k |
| --------------------------- | --------------: | --------------: | ------------: | ------------------: | -------: | -----------------------: |
| Serengeti embedded (C)      | 1,604,680 msg/s | 3,041,124 msg/s |        45,668 |            5.42 MiB |     1.16 |                 4.36 MiB |
| Serengeti embedded (Go)     | 1,405,741 msg/s | 3,043,154 msg/s |        45,655 |           12.23 MiB |     1.22 |                 4.36 MiB |
| Serengeti embedded (Python) | 1,399,273 msg/s | 3,006,207 msg/s |        46,936 |           16.41 MiB |     1.25 |                 4.36 MiB |
| Serengeti embedded (.NET)   | 1,404,438 msg/s | 3,622,160 msg/s |        46,559 |           40.80 MiB |     1.10 |                 4.53 MiB |
| Serengeti embedded (Node)   | 1,387,079 msg/s | 3,078,083 msg/s |        46,847 |           54.52 MiB |     1.05 |                 4.37 MiB |
| Serengeti embedded (Java)   | 1,462,667 msg/s | 3,122,957 msg/s |        45,769 |           60.35 MiB |     0.88 |                 4.35 MiB |
| Serengeti embedded (Wasm)   | 1,781,489 msg/s | 1,771,999 msg/s |        19,610 |           23.50 MiB |     2.16 |                 2.73 MiB |

The Wasm row is the `wasm32-wasip2` component under Wasmtime and is included automatically when `wasmtime` and the `wasm32-wasip2` Rust target are installed; its RSS is the whole `wasmtime` process, whose linear memory only grows, so an earlier workload can absorb part of the retained-message delta. Use `SKIP_WASM=1` to skip it.

```bash
# Run the embedded SDK benchmark (Python, Node.js, Java, Go, C#, C/C++, Wasm)
./benchmark/embedded-compare.sh
```

See [`benchmark/README.md`](https://github.com/rodneyosodo/serengeti/blob/main/benchmark/README.md) for environment knobs.

What the numbers show:

- Serengeti delivers the most messages per second in both fan-out runs: about 1.5× Rumqttd with one publisher and 2.8× with four, and 4–7× Mosquitto.
- It holds 1,000 idle clients in less than 3 MiB, at 0.70 KiB each; among the other brokers with an idle measurement (all but Rumqttd and VerneMQ, ²), the lowest is Mosquitto at 5.65 KiB.
- It accepts the most connections per second, ahead of FluxMQ and Mosquitto.
- Retained messages cost about 240 bytes each, less than every other broker except HiveMQ, whose JVM figure is not comparable (³). The Wasm row's lower figure is a linear-memory effect (¹).
- The Wasm build, sandboxed under Wasmtime, still out-delivers every non-Serengeti broker, at the cost of a ~25 MiB total idle process RSS (Wasmtime, the guest broker and 1,000 connected clients).

Run the comparison yourself against any set of running brokers:

```bash
cargo build --release -p serengeti --example loadgen
MESSAGES=50000 ./benchmark/compare.sh serengeti:5100 mosquitto:5104

# Or start every broker, including the Wasm build, in Docker and compare them all
docker compose -f benchmark/compose.yaml up -d --build
MESSAGES=50000 ./benchmark/compare.sh
```

See [`benchmark/README.md`](https://github.com/rodneyosodo/serengeti/blob/main/benchmark/README.md) for container targets and tunables.

## License

Apache 2.0
