# Benchmark results

Measured on 2026-12-01 with [`compare.sh`](./compare.sh) and
[`examples/loadgen.rs`](../examples/loadgen.rs).

Environment:

- AMD Ryzen 7 5700U, 16 vCPU, 22 GiB RAM, Linux 7.3.6
- Docker 29.10.1; every broker ran in a container with `nofile=65536`
- In-memory storage, authentication disabled
- QoS 0 fan-out, 64-byte payload, 50,000 published messages per run
- Median of 3 throughput runs; 2,000 fresh connections for the connection rate
- `VmRSS` read from the broker process (not `docker stats`)
- Idle memory: 1,000 connected clients
- Retained memory: RSS increase after 20,000 retained messages

Command:

```bash
cargo build --release --example loadgen
MESSAGES=50000 RUNS=3 CONNECTIONS=1000 RETAINED_MESSAGES=20000 \
  ./benchmark/compare.sh
```

| Broker    | 1 pub → 10 sub | 4 pub → 10 sub | Connections/s | Idle RSS @ 1k conns | KiB/conn | Retained RSS delta @ 20k |
| --------- | -------------: | -------------: | ------------: | ------------------: | -------: | -----------------------: |
| Serengeti |  1,758,172 msg/s |  2,668,575 msg/s |        10,326 |             2.25 MiB |     0.22 |                  7.03 MiB |
| Rumqttd   |  1,327,155 msg/s |  1,248,725 msg/s |           479 |            65.79 MiB |    61.63 |                 13.82 MiB |
| Mosquitto |    266,685 msg/s |    278,320 msg/s |        18,445 |             4.92 MiB |     0.87 |                  8.16 MiB |
| VerneMQ   |    499,476 msg/s |     16,157 msg/s |         4,802 |           128.54 MiB |    21.46 |                 41.11 MiB |
| FluxMQ    |    115,110 msg/s |    264,255 msg/s |        17,451 |            45.63 MiB |    12.33 |                 40.20 MiB |
| NanoMQ    |     87,873 msg/s |    118,373 msg/s |         8,413 |            14.90 MiB |    10.25 |                  7.18 MiB |
| HiveMQ    |     16,602 msg/s |      4,614 msg/s |         5,757 |           455.44 MiB |   165.85 |                 10.19 MiB |

VerneMQ and HiveMQ dropped messages during the four-publisher run, so their
four-publisher rates include the 30-second delivery timeout.

## Before/after Serengeti changes

Measured natively on the same host with the same generator, before the hot-path
and memory work in this release versus after:

| Metric | Before | After |
| ------ | -----: | ----: |
| Fan-out delivery, 1 pub → 10 subs (msg/s) | delivered 800 of 100,000, stalled, then disconnected on read-buffer overflow | 1.7–2.9M msg/s |
| Idle resident memory per connection | 12.7 KiB | 0.22–0.40 KiB |
| Idle connection model | one Tokio task, `Session`, mpsc channel and socket registration per client | shared parking task, no per-client task/session/channel |
| Connection state | 2 × 512 KiB virtual buffers per session | parked at 0 B until data; 2 × 64 B active buffers |
| Per-subscriber queue bound | 512K pointers (`buffer_size`) | 8,192 messages |
| Topic cost per delivery | one `String` allocation per subscriber | one `Arc<str>` refcount bump |
| Socket writes | one `write` syscall per PUBLISH | up to 64 messages / 64 KiB per write |
| Auth database per connection | deep clone of every user and ACL | shared `Arc` |
| Retained message storage | separate `Arc<Message>` per entry | inline message, shared topic/payload `Arc`s |

The read-buffer overflow was the largest single correctness/performance issue:
a pipelined publisher could make the broker read faster than it decoded, grow
the per-session buffer to the 10 MiB limit, and disconnect.
