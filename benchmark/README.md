# MQTT Broker Benchmark Suite

## Overview

This suite provides comprehensive testing and benchmarking capabilities for MQTT brokers.

## Scripts

### 1. `test_connection.sh`

Tests basic MQTT connectivity for all brokers in `compose.yaml`.

**Features:**

- Dynamically extracts broker ports from compose.yaml
- Tests connection, publish, and subscribe/publish/subscribe functionality
- Provides detailed pass/fail status for each broker

**Usage:**

```bash
./test_connection.sh
```

### 2. `load_test.sh`

Runs performance tests on a single MQTT broker.

**Features:**

- Tests 6 different performance metrics:
  1. Single client throughput (10,000 messages)
  2. Multiple clients throughput (100 clients × 100 messages = 10,000 total)
  3. Pub/Sub pattern (1 publisher, 10 subscribers, 10,000 deliveries)
  4. Connection rate (1,000 connections)
  5. Retained messages (1,000 retained messages)
  6. Large payload performance (10KB messages × 1,000)

**Usage:**

```bash
# Test broker on port 5100 (default)
./load_test.sh

# Test specific broker on port 5101
./load_test.sh 5101
```

**Environment Variables:**

- `BROKER_HOST`: Target host (default: `localhost`)

### 3. `compare.sh`

Dependency-free comparison of throughput, connection rate, idle-connection memory and retained-message memory across any set of running brokers. It uses `crates/serengeti/examples/loadgen.rs`, a small raw MQTT 3.1.1 load generator that is built with:

```bash
cargo build --release -p serengeti --example loadgen
```

**Features:**

- Measures delivered messages/second for `1 publisher -> 10 subscribers` and `4 publishers -> 10 subscribers` (median of 3 runs)
- Measures connection rate with 2,000 fresh connections
- Samples broker RSS after 1,000 idle connections and reports KiB/connection
- Samples the RSS delta caused by 20,000 retained messages, which isolates retained-storage cost from process/container baseline
- Works with native processes (`name:port`) and Docker containers (`name:port:container`); container RSS is read from the broker process, not from `docker stats`

**Usage:**

```bash
# Native processes
./benchmark/compare.sh serengeti:5100 mosquitto:5104

# Docker containers
./benchmark/compare.sh \
  bench-serengeti:5100:bench-serengeti \
  bench-nanomq:5101:bench-nanomq \
  bench-mosquitto:5104:bench-mosquitto \
  bench-rumqttd:5107:bench-rumqttd
```

Tunables: `MESSAGES`, `RUNS`, `CONNECTIONS`, `RETAINED_MESSAGES`, `SUBSCRIBE`, `LOADGEN`, `RESULTS_DIR`. Raw output is written to `/tmp/mqtt_compare_results/raw.txt`. The optional third target field can be a container name (existing Docker brokers) or `pid:<path>` to read RSS from a process pidfile (used for language SDK hosts whose process names are generic, like `node` or `java`).

The `serengeti-benchmark-serengeti-wasm` service (port 5125) runs Serengeti's `wasm32-wasip2` build under Wasmtime. Compose builds it from this checkout with [`Dockerfile.wasm`](./Dockerfile.wasm), so it goes through the same Docker networking as the other brokers. Its memory columns are the `wasmtime` process RSS, which includes the runtime and the module's linear memory. Linear memory only grows, so the retained delta is 0 when an earlier test has already grown the heap enough.

### 4. `embedded-compare.sh`

Benchmarks the Serengeti broker embedded in-process through each language SDK using the same metrics as `compare.sh`. It builds/starts host servers for Python, Node.js, Java, Go, C#, and C/C++ (and the Wasm/Wasmtime component when `wasmtime` and the `wasm32-wasip2` target are installed), then runs `compare.sh` against all of them and prints the table.

**Usage:**

```bash
./benchmark/embedded-compare.sh

# smaller/faster run or custom ports
MESSAGES=10000 RUNS=1 CONNECTIONS=200 RETAINED_MESSAGES=1000 \
  BASE_PORT=5140 ./benchmark/embedded-compare.sh
```

**Environment knobs:**

- `MESSAGES` (default `50000`), `RUNS` (`3`), `CONNECTIONS` (`1000`), `RETAINED_MESSAGES` (`20000`), `BASE_PORT` (`5140`)
- `DOTNET` path to the dotnet executable (or `SKIP_CSHARP=1`)
- `SKIP_WASM=1` to skip the Wasm/Wasmtime row even when available
- `SERENGETI_EMBEDDED_BENCH_DIR` scratch/log directory (default `/tmp/serengeti-embedded-bench`)

Requirements: the toolchains/SDKs listed in [`../sdks/README.md`](../sdks/README.md) (Python 3, Node.js, JDK 22+, Go with cgo, .NET 8, C compiler); for the Wasm row, `wasmtime` and the `wasm32-wasip2` rustup target (`rustup target add wasm32-wasip2`).

The embedded servers live in [`embedded/`](./embedded): each one starts the broker on `--host/--port` via its language SDK and stays alive until SIGTERM. Because the broker runs on its own Rust runtime thread inside each host process, throughput tracks the native broker while idle RSS includes the host language runtime (C is the smallest baseline; Java/.NET/Node include their runtimes). The Wasm row runs `serengeti.wasm` under `wasmtime` with `-S inherit-network -S tcp`, so its RSS is the Wasmtime process including the guest's linear memory.

### 5. `benchmark_all_brokers.sh`

Runs load tests on all brokers in `compose.yaml` and generates a comparison table.

**Features:**

- Benchmarks all MQTT brokers sequentially
- Collects performance metrics for each broker
- Displays results in a formatted table
- Exports results to CSV format

**Usage:**

```bash
./benchmark_all_brokers.sh
```

**Output:**

- Console table with performance comparison
- CSV file: `/tmp/mqtt_benchmark_results/benchmark_results.csv`

## Compose File

The `compose.yaml` defines the following MQTT brokers:

| Broker    | Container Port | Host Port |
| --------- | -------------- | --------- |
| Serengeti | 1883           | 5100      |
| NanoMQ    | 1883           | 5101      |
| Mosquitto | 5104           | 5104      |
| Rumqttd   | 1883           | 5107      |
| VerneMQ   | 1883           | 5113      |
| HiveMQ    | 1883           | 5118      |
| FluxMQ    | 1883           | 5119      |

## Requirements

- Docker and Docker Compose
- `mosquitto-clients` package (mosquitto_pub, mosquitto_sub)
- `netcat` (nc)
- `bc` (for calculations)

**Install dependencies:**

```bash
sudo apt install mosquitto-clients netcat bc
```

## Starting Brokers

```bash
cd /path/to/serengeti/benchmark
docker compose up -d
```

## Stopping Brokers

```bash
docker compose down
```

## Example Workflow

```bash
# 1. Start all brokers
docker compose up -d

# 2. Verify connectivity
./test_connection.sh

# 3. Run full benchmark suite
./benchmark_all_brokers.sh

# 4. View results
cat /tmp/mqtt_benchmark_results/benchmark_results.csv

# 5. Stop brokers
docker compose down
```

## Performance Metrics

The following metrics are collected for each broker:

1. **Single Client Throughput**: Messages/second with one publisher
2. **Multi Client Throughput**: Messages/second with 100 concurrent publishers
3. **Pub/Sub Throughput**: Deliveries/second to 10 subscribers
4. **Connection Rate**: Connections/second
5. **Retained Time**: Seconds to receive 1,000 retained messages
6. **Large Payload Throughput**: Messages/second with 10KB payloads
7. **Bandwidth**: Megabytes/second with large payloads
