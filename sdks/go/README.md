# Serengeti Go SDK

Embed the Serengeti MQTT 3.1.1 / 5.0 broker inside a Go process using cgo. The broker runs on its own runtime thread inside the Go process and listens on a local TCP port.

## Requirements

- Go 1.22+ with cgo enabled (`CGO_ENABLED=1`) and a C compiler
- The native Serengeti library built once:

```bash
cargo build --release -p serengeti-ffi
# Linux:   target/release/libserengeti.so
# macOS:   target/release/libserengeti.dylib
# Windows: target/release/serengeti.dll
```

## Use in your program

The module is published from this repository:

```bash
go get github.com/rodneyosodo/serengeti/sdks/go
```

From a checkout, use a `replace` directive or run inside `sdks/go`:

```go
replace github.com/rodneyosodo/serengeti/sdks/go => /path/to/serengeti/sdks/go
```

Because cgo links against `libserengeti`, point the linker at the native library (or install it in a standard linker/library path):

```bash
export CGO_LDFLAGS="-L/path/to/serengeti/target/release -Wl,-rpath,/path/to/serengeti/target/release"
```

The C header is packaged inside this module (`serengeti.h`) and found
automatically via `#cgo CFLAGS: -I${SRCDIR}`.

## Quickstart

```go
package main

import (
    "fmt"

    serengeti "github.com/rodneyosodo/serengeti/sdks/go"
)

func main() {
    broker, err := serengeti.StartDefault() // 127.0.0.1, OS-assigned port
    if err != nil {
        panic(err)
    }
    defer broker.Close()

    fmt.Println("MQTT broker listening on", broker.Address())

    // Connect paho.mqtt.golang or any MQTT 3.1.1/5.0 client to
    // broker.Host() and broker.Port().
}
```

With options:

```go
broker, err := serengeti.Start(serengeti.Config{
    Host:          "127.0.0.1", // "0.0.0.0" to expose on the network
    Port:          0,           // 0 = OS-assigned free port
    AuthFile:      "./auth.json",
    StoragePath:   "./retained.redb",
    WorkerThreads: 2,
})
if err != nil {
    panic(err)
}
defer broker.Close()
```

`Config` fields: `Host`, `Port` (`uint16`), `AuthFile`, `StoragePath`, `BufferSize`, `SocketBacklog`, `MaxReadBufferSize`, `MaxRetainedBufferSize`, `MaxPacketErrors`, `MessageSendTimeout`, `WorkerThreads`. Zero values use broker defaults. Use `StartWithJSON(rawJSON)` for the raw C ABI config.

### API

| Member                | Description                                   |
| --------------------- | --------------------------------------------- |
| `Start(Config)`       | Start a broker from structured options        |
| `StartDefault()`      | Start on `127.0.0.1` with an OS-assigned port |
| `StartWithJSON(json)` | Start from raw JSON config                    |
| `broker.Host()`       | Configured bind host                          |
| `broker.Port()`       | Actual bound TCP port                         |
| `broker.Address()`    | `host:port` string                            |
| `broker.Running()`    | Whether the broker is running                 |
| `broker.Stop()`       | Gracefully stop (idempotent)                  |
| `broker.Close()`      | Stop and free the native handle (idempotent)  |
| `LibraryVersion()`    | Version string from the native library        |

## Example and tests

```bash
cd sdks/go
export CGO_LDFLAGS="-L$PWD/../../target/release -Wl,-rpath,$PWD/../../target/release"

go test -count=1 -v ./...
go run ./cmd/example          # minimal embedded broker
go run ./cmd/embed-server --port 1883   # host server for benchmarks/scripts
```

## Wasm alternative

For sandboxed or portable hosts, the same broker also ships as a Wasm component for Wasmtime-compatible runtimes with WASI sockets; see [`../wasm/README.md`](../wasm/README.md).

See [`../README.md`](../README.md) for shared options, the C ABI, and embedding benchmarks for the other languages.
