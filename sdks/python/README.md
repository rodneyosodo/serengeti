# Serengeti Python SDK

Embed the Serengeti MQTT 3.1.1 / 5.0 broker inside a Python process. No standalone server, daemon, or container is needed: the broker runs on its own runtime thread in your process and listens on a local TCP port.

## Requirements

- Python 3.9+ (`ctypes` is in the standard library; no Python dependencies for the SDK itself)
- The native Serengeti library built once:

```bash
cargo build --release -p serengeti-ffi
# Linux:   target/release/libserengeti.so
# macOS:   target/release/libserengeti.dylib
# Windows: target/release/serengeti.dll
```

The SDK finds `libserengeti` through `SERENGETI_LIBRARY` (a file or directory), `target/release` / `target/debug` next to the current directory or repository root, or the system loader. The PyPI package is pure Python and does not bundle the native library; install the C SDK archive or set `SERENGETI_LIBRARY` to the `libserengeti` file or directory.

## Install

Releases are published to PyPI as `serengeti`:

```bash
pip install serengeti
```

Or install from a repository checkout:

```bash
pip install ./sdks/python
```

Or without installing, point `PYTHONPATH` at the SDK:

```bash
export PYTHONPATH="$PWD/sdks/python"
```

## Quickstart

The quickstart uses the `paho-mqtt` 2+ client library (install it separately;
it is not a dependency of the Serengeti SDK):

```bash
pip install "paho-mqtt>=2"
```

```python
from serengeti import SerengetiBroker
import paho.mqtt.client as mqtt  # or any MQTT 3.1.1/5.0 client

with SerengetiBroker() as broker:          # 127.0.0.1, OS-assigned port
    print(f"MQTT broker listening on {broker.host}:{broker.port}")

    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="my-app")
    client.connect(broker.host, broker.port, keepalive=30)
    client.loop_start()
    # client.publish("sensors/temp", b"22")
    client.disconnect()
    client.loop_stop()
```

The broker starts when `SerengetiBroker` is constructed and stops on `close()` (or when leaving the `with` block).

### Options

```python
with SerengetiBroker(
    host="127.0.0.1",           # use "0.0.0.0" to expose on the network
    port=1883,                  # 0 = ask the OS for a free port
    auth_file="./auth.json",    # optional auth + ACL file
    storage_path="./retained.redb",  # optional persistent retained storage
    worker_threads=2,
    max_read_buffer_size=10 * 1024 * 1024,
) as broker:
    ...
```

Supported keyword options: `host`, `port`, `auth_file`, `storage_path`, `buffer_size`, `socket_backlog`, `max_read_buffer_size`, `max_retained_buffer_size`, `max_packet_errors`, `message_send_timeout`, `worker_threads`. Pass `config={...}` to supply any of these as a dict.

### API

| Member                             | Description                                                   |
| ---------------------------------- | ------------------------------------------------------------- |
| `SerengetiBroker(**options)`       | Start a broker immediately                                    |
| `SerengetiBroker.start(**options)` | Classmethod equivalent to the constructor                     |
| `broker.host`                      | Configured bind host                                          |
| `broker.port`                      | Actual bound TCP port                                         |
| `broker.address`                   | `(host, port)` tuple                                          |
| `broker.running`                   | Whether the broker is running                                 |
| `broker.stop()`                    | Gracefully stop the broker (idempotent)                       |
| `broker.close()`                   | Stop and release the native handle; context manager supported |
| `find_library()`                   | Path/name of the loaded native library                        |
| `library_version()`                | Version string from the native library                        |

## Example and tests

```bash
# Example (needs paho-mqtt: pip install paho-mqtt)
PYTHONPATH=sdks/python python3 sdks/python/examples/pubsub.py

# Tests
PYTHONPATH=sdks/python python3 -m unittest discover -s sdks/python/tests -v
```

## Wasm alternative

For sandboxed or portable hosts, the same broker also ships as a Wasm component for Wasmtime-compatible runtimes with WASI sockets; see the [Wasm SDK README](https://github.com/rodneyosodo/serengeti/blob/main/sdks/wasm/README.md).

See the [SDK overview](https://github.com/rodneyosodo/serengeti/blob/main/sdks/README.md) for shared options, the C ABI, and embedding benchmarks for the other languages.
