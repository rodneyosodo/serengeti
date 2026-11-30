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
cargo run --release
```

```bash
mosquitto_sub -h localhost -t "test/topic" -v
mosquitto_pub -h localhost -t "test/topic" -m "Hello"
```

## Configuration

```bash
cargo run --release -- --enable-auth --auth-file example-auth.json --storage redb --port 1883
```

Full documentation at [docs](./docs).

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

| Metric                   | Unit     | Description                                          |
| ------------------------ | -------- | ---------------------------------------------------- |
| Single Client Throughput | msg/sec  | Messages per second from a single client             |
| Multi Client Throughput  | msg/sec  | Messages per second from multiple concurrent clients |
| Pub/Sub Throughput       | msg/sec  | Message delivery rate in publish/subscribe pattern   |
| Connection Rate          | conn/sec | Connections per second                               |
| Retained Time            | s        | Seconds to receive retained messages                 |
| Large Payload Throughput | msg/sec  | Messages per second for large payloads               |
| Bandwidth                | MB/sec   | Megabytes per second for large payload transfers     |

| Broker    | Port | Single Client Throughput | Multi Client Throughput | Pub/Sub Throughput | Connection Rate | Retained Time | Large Payload Throughput | Bandwidth |
| --------- | ---- | ------------------------ | ----------------------- | ------------------ | --------------- | ------------- | ------------------------ | --------- |
| Serengeti | 5100 | 69                       | 1491                    | 1350               | 1158            | 0.014338045   | 1069                     | 10        |
| NanoMQ    | 5101 | 56                       | 1302                    | 1270               | 1040            | 1.026433627   | 652                      | 6         |
| Mosquitto | 5104 | 54                       | 1138                    | 1210               | 1129            | 1.057383045   | 1031                     | 10        |
| Rumqttd   | 5107 | 17                       | 270                     | 1233               | 478             | 5.003869522   | 478                      | 4         |
| VerneMQ   | 5113 | 49                       | 1202                    | 1725               | 1138            | 1.017719902   | 1121                     | 10        |
| HiveMQ    | 5118 | 23                       | 554                     | 1603               | 1302            | 1.034891739   | 896                      | 8         |

These tests were run on a Minisforum UM773 Lite with the following configuration:

- AMD Ryzen 7 7735HS with Radeon Graphics
- 16 CPU cores @ 4586.167 MHz
- 32 GB RAM
- Linux 6.13.8-arch1-1 x86_64
- 1 TB NVMe SSD

The test script can be found at [benchmark/benchmark_all_brokers.sh](./benchmark/benchmark_all_brokers.sh).

## License

Apache 2.0
