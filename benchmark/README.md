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

### 3. `benchmark_all_brokers.sh`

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

## Troubleshooting

### Port conflicts

If you get port conflicts, ensure no other services are using ports 5100-5118.

### Broker not responding

Check if brokers are running:

```bash
docker compose ps
```

View broker logs:

```bash
docker compose logs serengeti-benchmark-serengeti
```

### Insufficient resources

The benchmark can be resource-intensive. Ensure you have adequate CPU and memory.

## Notes

- Tests use QoS 0 for maximum throughput
- Large payload tests use 10KB messages
- Connection tests create 1,000 temporary connections
- Each broker test takes approximately 1-2 minutes
- Total benchmark time: ~6-12 minutes for all brokers
