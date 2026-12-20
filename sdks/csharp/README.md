# Serengeti C# / .NET SDK

Embed the Serengeti MQTT 3.1.1 / 5.0 broker inside a .NET process via P/Invoke. The broker runs on its own runtime thread inside the process and listens on a local TCP port.

## Requirements

- .NET 8 SDK/runtime (the library targets `net8.0`)
- The native Serengeti library built once:

```bash
cargo build --release -p serengeti-ffi
# Linux:   target/release/libserengeti.so
# macOS:   target/release/libserengeti.dylib
# Windows: target/release/serengeti.dll
```

The SDK finds `libserengeti` through `SERENGETI_LIBRARY` (file or directory), `target/release` / `target/debug` next to the current directory, its parent directories, or the application base directory, falling back to the system loader.

## Add to your project

Reference [`src/Serengeti/Serengeti.csproj`](./src/Serengeti/Serengeti.csproj) from your project:

```xml
<ItemGroup>
  <ProjectReference Include="path/to/serengeti/sdks/csharp/src/Serengeti/Serengeti.csproj" />
</ItemGroup>
```

## Quickstart

```csharp
using Serengeti;

using var broker = SerengetiBroker.Start(); // 127.0.0.1, OS-assigned port
Console.WriteLine($"MQTT broker listening on {broker.Address}");

// Connect MQTTnet, Eclipse Paho .NET, or any MQTT 3.1.1/5.0 client to
// broker.Host and broker.Port. The broker stops and frees resources on dispose.
```

With options via the builder:

```csharp
using var broker = SerengetiBroker.CreateBuilder()
    .WithHost("127.0.0.1")          // "0.0.0.0" to expose on the network
    .WithPort(0)                    // 0 = OS-assigned free port
    .WithAuthFile("./auth.json")    // optional auth + ACL file
    .WithStoragePath("./retained.redb")
    .WithWorkerThreads(2)
    .Start();
```

### API

| Member                                | Description                                     |
| ------------------------------------- | ----------------------------------------------- |
| `SerengetiBroker.Start()`             | Start with defaults (`127.0.0.1`, port `0`)     |
| `SerengetiBroker.Start(host, port)`   | Start on a specific host and port               |
| `SerengetiBroker.StartWithJson(json)` | Start from raw JSON config                      |
| `SerengetiBroker.CreateBuilder()`     | Fluent options builder                          |
| `broker.Host`                         | Configured bind host                            |
| `broker.Port`                         | Actual bound TCP port                           |
| `broker.Address`                      | `host:port` string                              |
| `broker.Running`                      | Whether the broker is running                   |
| `broker.Stop()`                       | Gracefully stop (idempotent)                    |
| `broker.Dispose()`                    | Stop and free the native handle (`IDisposable`) |
| `SerengetiBroker.FindLibrary()`       | Resolved native library path                    |
| `SerengetiBroker.LibraryVersion`      | Version string from the native library          |

Builder methods: `WithHost`, `WithPort`, `WithAuthFile`, `WithStoragePath`, `WithBufferSize`, `WithSocketBacklog`, `WithMaxReadBufferSize`, `WithMaxRetainedBufferSize`, `WithMaxPacketErrors`, `WithMessageSendTimeout`, `WithWorkerThreads`, `Start()`.

## Example and tests

```bash
# Example
dotnet run --project sdks/csharp/examples/PubSubExample/PubSubExample.csproj -c Release

# Tests
dotnet run --project sdks/csharp/tests/Serengeti.Tests/Serengeti.Tests.csproj -c Release
```

Set `SERENGETI_LIBRARY` if the native library is not under `target/release` or a system library path.

## Wasm alternative

For sandboxed or portable hosts, the same broker also ships as a Wasm component for Wasmtime-compatible runtimes with WASI sockets; see [`../wasm/README.md`](../wasm/README.md).

See [`../README.md`](../README.md) for shared options, the C ABI, and embedding benchmarks for the other languages.
