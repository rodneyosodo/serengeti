# Serengeti embedding SDKs

Serengeti can be embedded in-process in Python, Node.js, Java, C#, Go, and C/C++ instead of running the standalone `serengeti` server. Each SDK starts and stops the broker inside your application's process:

The broker runs on its own background runtime thread inside the host process, listens on a local TCP port by default (`127.0.0.1:0` picks an OS-assigned free port), and shuts down gracefully with the SDK's stop/close/dispose method. No external server binary, daemon, or container is required.

## How it is built

- `serengeti::embedded` (Rust) is the in-process embedding API (`EmbeddedBroker`, `EmbeddedConfig`). It exposes `Broker::bind` / `Broker::serve` and reports the actual bound port, including when port `0` is used.
- `crates/serengeti-ffi` compiles that API into a stable C ABI shared library: `libserengeti.so` (Linux), `libserengeti.dylib` (macOS), `serengeti.dll` (Windows), plus a static `libserengeti.a`. See [`c/include/serengeti.h`](./c/include/serengeti.h).
- Each language SDK is a thin, idiomatic wrapper around that C ABI. Build the library once and all wrappers can use it:

```bash
cargo build --release -p serengeti-ffi
# -> target/release/libserengeti.so  (or .dylib / serengeti.dll)
```

The SDKs locate the library from `SERENGETI_LIBRARY` (a file path or directory containing it), or from `target/release` / `target/debug` next to the current directory or repository root. Python, Node.js, C#, and C/C++ additionally fall back to the system loader when no filesystem candidate matches (Node.js passes the bare library name to `dlopen`; C# uses `NativeLibrary.TryLoad`; Python uses `ctypes.util.find_library`). Java does not search system library directories: when installing `libserengeti` outside the repository/package candidates, set `SERENGETI_LIBRARY` (or `-Dserengeti.library`) to its path. The Go SDK links with cgo; set `CGO_LDFLAGS` as shown below or install the library system-wide.

Each SDK directory has its own README with install steps, quickstart, API, and test commands; the same guides are also in the documentation site under [Embedding](https://github.com/rodneyosodo/serengeti/tree/main/docs/content/docs).

## Requirements

| Language  | SDK path                                             | Requirement                                                                            |
| --------- | ---------------------------------------------------- | -------------------------------------------------------------------------------------- |
| Python    | [`python/`](./python) · [README](./python/README.md) | Python 3.9+ (`ctypes`, stdlib only); `paho-mqtt` for the example/tests                 |
| Node.js   | [`node/`](./node) · [README](./node/README.md)       | Node 18+ and a C compiler to build the tiny N-API shim (Linux/macOS build script; Windows install skips addon build) |
| Java      | [`java/`](./java) · [README](./java/README.md)       | JDK 22+ (Foreign Function & Memory API); run with `--enable-native-access=ALL-UNNAMED` |
| C# / .NET | [`csharp/`](./csharp) · [README](./csharp/README.md) | .NET 8 SDK/runtime                                                                     |
| Go        | [`go/`](./go) · [README](./go/README.md)             | Go 1.22+ with cgo and a C compiler                                                     |
| C / C++   | [`c/`](./c) · [README](./c/README.md)                | C11/C++ compiler, include `c/include/serengeti.h`                                      |
| Wasm      | [`wasm/`](./wasm) · [README](./wasm/README.md)       | Wasmtime-compatible runtime with WASI sockets; `wasm32-wasip2` target                  |

## Quick starts

All SDKs default to `host = "127.0.0.1"`, `port = 0` (ephemeral). Use the broker's reported host/port with any MQTT client library, for example `paho-mqtt`, `mqtt.js`, `paho.mqtt.golang`, or Eclipse Paho Java/.NET.

### Python

Released on PyPI as `serengeti`:

```bash
pip install serengeti
```

```python
from serengeti import SerengetiBroker

with SerengetiBroker() as broker:          # or SerengetiBroker(port=1883)
    print(broker.host, broker.port, broker.address)
    # paho client.connect(broker.host, broker.port)
    # publish/subscribe with any MQTT 3.1.1 or 5.0 client
```

Options: `SerengetiBroker(host=..., port=..., auth_file=..., storage_path=..., buffer_size=..., socket_backlog=..., max_read_buffer_size=..., max_retained_buffer_size=..., max_packet_errors=..., message_send_timeout=..., worker_threads=...)`, plus `config={...}` for raw snake_case options. Methods: `.start()`, `.stop()`, `.close()`, context manager; properties `.host`, `.port`, `.address`, `.running`. `find_library()`, `library_version()`.

Run the example:

```bash
PYTHONPATH=sdks/python python3 sdks/python/examples/pubsub.py
```

### Node.js

Released on npm as `serengeti-mqtt`:

```bash
npm install serengeti-mqtt
```

```js
const { SerengetiBroker } = require("serengeti-mqtt");

const broker = new SerengetiBroker(); // { host, port, authFile, ... }
console.log(broker.address); // 127.0.0.1:<port>
// connect any MQTT client to broker.host and broker.port
broker.close(); // or broker.stop(); `using` requires Node 24+
```

Options use camelCase (`authFile`, `storagePath`, `bufferSize`, ...) or snake_case JSON names; unknown options throw `TypeError`. Methods: `start()` static factory, `.stop()`, `.close()`, `Symbol.dispose`; properties `.host`, `.port`, `.address`, `.running`, `.version`; module exports `findLibrary()` and `libraryVersion()`.

Build the addon with `node sdks/node/scripts/build-addon.js` (or `npm run build` inside `sdks/node`).

### Java

Released to Maven Central as `io.github.rodneyosodo:serengeti`:

```xml
<dependency>
  <groupId>io.github.rodneyosodo</groupId>
  <artifactId>serengeti</artifactId>
  <version>0.7.8</version>
</dependency>
```

```java
import io.serengeti.SerengetiBroker;

try (SerengetiBroker broker = SerengetiBroker.start()) {
    System.out.println(broker.address());
    // connect an MQTT client to broker.host() and broker.port()
}
```

Or use the builder:

```java
SerengetiBroker broker = SerengetiBroker.builder()
    .host("127.0.0.1")
    .port(0)
    .authFile("/path/auth.json")
    .storagePath("/tmp/retained.redb")
    .start();
```

Run with `java --enable-native-access=ALL-UNNAMED ...` on newer JDKs. Methods: `start()`, `start(host, port)`, `startWithJson(json)`, `builder()` (`host`, `port`, `authFile`, `storagePath`, `bufferSize`, `socketBacklog`, `maxReadBufferSize`, `maxRetainedBufferSize`, `maxPacketErrors`, `messageSendTimeout`, `workerThreads`, `start()`), `.stop()`, `.close()` (`AutoCloseable`); properties `.host()`, `.port()`, `.address()`, `.running()`; statics `findLibrary()`, `libraryVersion()`.

### C# / .NET

Released on NuGet as `Serengeti`:

```bash
dotnet add package Serengeti --version 0.7.8
```

```csharp
using Serengeti;

using var broker = SerengetiBroker.Start();
Console.WriteLine(broker.Address);
// connect an MQTT client to broker.Host and broker.Port
```

Or with options:

```csharp
using var broker = SerengetiBroker.CreateBuilder()
    .WithHost("127.0.0.1")
    .WithPort(0)
    .WithAuthFile("/path/auth.json")
    .WithStoragePath("/tmp/retained.redb")
    .Start();
```

Methods: `Start()`, `Start(host, port)`, `StartWithJson(json)`, `CreateBuilder()` (`WithHost`, `WithPort`, `WithAuthFile`, `WithStoragePath`, `WithBufferSize`, `WithSocketBacklog`, `WithMaxReadBufferSize`, `WithMaxRetainedBufferSize`, `WithMaxPacketErrors`, `WithMessageSendTimeout`, `WithWorkerThreads`, `Start()`), `.Stop()`, `.Dispose()`; properties `.Host`, `.Port`, `.Address`, `.Running`; statics `FindLibrary()`, `LibraryVersion`.

### Go

Releases are tagged as `sdks/go/v<version>` for the Go module proxy:

```bash
go get github.com/rodneyosodo/serengeti/sdks/go@latest
```

```go
broker, err := serengeti.StartDefault()
if err != nil { panic(err) }
defer broker.Close()
fmt.Println(broker.Address()) // connect MQTT clients to broker.Host(), broker.Port()
```

Link against the native library with `CGO_LDFLAGS`, or use the C SDK's
pkg-config metadata (`CGO_CFLAGS="$(pkg-config --cflags serengeti)"`,
`CGO_LDFLAGS="$(pkg-config --libs serengeti)"`):

```bash
cd sdks/go
CGO_LDFLAGS="-L$PWD/../../target/release -Wl,-rpath,$PWD/../../target/release" go test ./...
```

Options via `serengeti.Config{Host, Port, AuthFile, StoragePath, BufferSize, SocketBacklog, MaxReadBufferSize, MaxRetainedBufferSize, MaxPacketErrors, MessageSendTimeout, WorkerThreads}`, or `StartWithJSON(rawJSON)`. Methods: `Start`, `StartDefault`, `StartWithJSON`, `.Host()`, `.Port()`, `.Address()`, `.Running()`, `.Stop()`, `.Close()`; `LibraryVersion()`.

### C and C++

Include [`c/include/serengeti.h`](./c/include/serengeti.h) and link with `-lserengeti`:

```c
#include "serengeti.h"

char *error = NULL;
SerengetiBroker *broker = serengeti_broker_start("{\"port\":0}", &error);
if (!broker) { fprintf(stderr, "%s\n", error); serengeti_string_free(error); return 1; }
printf("MQTT on %s:%u\n", serengeti_broker_host(broker), serengeti_broker_port(broker));
serengeti_broker_free(broker);
```

See [`c/example.c`](./c/example.c) for a compilable example.

## Configuration

Every SDK accepts the same snake_case options (JSON in FFI, kwargs/options in wrappers):

| Option                     | Default       | Description                                                            |
| -------------------------- | ------------- | ---------------------------------------------------------------------- |
| `host`                     | `"127.0.0.1"` | Bind address. Use `"0.0.0.0"` to expose on the network.                |
| `port`                     | `0`           | TCP port; `0` asks the OS for a free port.                             |
| `auth_file`                | none          | Path to a Serengeti auth JSON file (enables username/password + ACLs). |
| `storage_path`             | none (memory) | Redb file path for persistent retained messages (native only).         |
| `buffer_size`              | `524288`      | Socket send/receive buffer size.                                       |
| `socket_backlog`           | `1024`        | TCP listen backlog.                                                    |
| `max_read_buffer_size`     | `10485760`    | Maximum client read buffer.                                            |
| `max_retained_buffer_size` | `1048576`     | Maximum cumulative encoded retained-delivery buffer size.              |
| `max_packet_errors`        | `100`         | Packet errors before disconnect.                                       |
| `message_send_timeout`     | `5`           | QoS 1/2 send timeout in seconds.                                       |
| `worker_threads`           | `0`           | Tokio worker threads; 0 = half available CPUs (min 1).                 |

`auth_file` and `storage_path` paths are resolved relative to the host process's working directory.

## Testing

```bash
# Builds the FFI library and runs C, Python, Node, Java, Go, and C# tests/examples
bash sdks/test.sh
# or
make sdk-test
```

The tests start embedded brokers on ephemeral ports and exchange real MQTT 3.1.1 QoS 1 messages (plus retained messages) against each broker. Set `SKIP_CSHARP=1` to skip .NET when the SDK is not installed, or `DOTNET=/path/to/dotnet` to select a local .NET SDK.

## Benchmarks

Each SDK has a host server under [`../benchmark/embedded/`](../benchmark/embedded) used by:

```bash
./benchmark/embedded-compare.sh   # or: make embedded-bench
```

It compares Python, Node.js, Java, Go, C#, and C across throughput, connection rate, idle RSS, KiB/connection, and retained-message RSS using the same load generator as `benchmark/compare.sh`. See [`../benchmark/README.md`](../benchmark/README.md) and the main README table for results and environment knobs.

## Rust

Rust applications can use the crate directly (no FFI):

```rust
use serengeti::embedded::{EmbeddedBroker, EmbeddedConfig};

let mut broker = EmbeddedBroker::start(EmbeddedConfig {
    port: 0,
    ..Default::default()
})?;
println!("MQTT on {}", broker.local_addr());
// ...
broker.shutdown()?;
```

## WebAssembly

Serengeti also ships as a Wasm component (`serengeti.wasm`, built for `wasm32-wasip2`) for sandboxed hosts running a Wasmtime-compatible runtime with WASI sockets (`wasmtime run -S inherit-network -S tcp ...`). It is an alternative to the native FFI SDKs when you need portability/sandboxing rather than direct native library calls; in-memory storage only, and networking depends on the Wasm host's socket support. See [`wasm/README.md`](./wasm/README.md) and [`../docs/content/docs/embedding-wasm.mdx`](../docs/content/docs/embedding-wasm.mdx).
