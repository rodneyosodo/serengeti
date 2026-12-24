# Serengeti Node.js SDK

Embed the Serengeti MQTT 3.1.1 / 5.0 broker inside a Node.js process. The broker runs on its own runtime thread inside the Node process and listens on a local TCP port, so no external server is required.

## Requirements

- Node.js 18+ (Node 24+ is required for `using` declarations; use
  `try/finally` with `broker.close()` on older releases)
- A C compiler (`cc`/`gcc`/`clang`) and Node headers (`node_api.h`) to build
  the tiny N-API shim. The supplied `scripts/build-addon.js` build workflow is
  supported on Linux and macOS only; on Windows the npm install lifecycle skips
  addon compilation with a warning. Build the addon under WSL or with a
  POSIX-compatible toolchain.
- The native Serengeti library built once:

```bash
cargo build --release -p serengeti-ffi
# Linux:   target/release/libserengeti.so
# macOS:   target/release/libserengeti.dylib
# Windows: target/release/serengeti.dll
```

The SDK finds `libserengeti` through `SERENGETI_LIBRARY` (file or directory), `target/release` / `target/debug` next to the current directory or repository root, or the system loader (via `dlopen` when no filesystem candidate matches). The npm package builds the small N-API addon on install but does not bundle the native `libserengeti` library; install the C SDK archive or set `SERENGETI_LIBRARY` to the library file or directory.

## Install

Releases are published to npm as `serengeti-mqtt`:

```bash
npm install serengeti-mqtt
```

Or install from a repository checkout:

```bash
npm install ./sdks/node        # runs the addon build script on install
```

On Linux and macOS the package's install lifecycle builds the addon
automatically. You can also install without running lifecycle scripts and
build the addon explicitly:

```bash
npm install --ignore-scripts serengeti-mqtt
node node_modules/serengeti-mqtt/scripts/build-addon.js
```

On Windows, lifecycle addon compilation is skipped with a warning; use WSL or a
POSIX-compatible toolchain to build the addon.

To build the addon directly from a checkout without installing:

```bash
node sdks/node/scripts/build-addon.js
```

`NODE_INCLUDE_DIR` can be set if your Node headers are not in a standard location (for example `/usr/include/node`).

## Quickstart

```js
const { SerengetiBroker } = require("./sdks/node"); // or "serengeti-mqtt" when installed

const broker = new SerengetiBroker(); // 127.0.0.1, OS-assigned port
console.log(`MQTT broker listening on ${broker.address}`); // 127.0.0.1:<port>

// Connect mqtt.js or any MQTT 3.1.1/5.0 client to broker.host / broker.port
// const client = mqtt.connect(`mqtt://${broker.host}:${broker.port}`);

broker.close(); // or broker.stop()
```

Using a `using` declaration requires Node 24+ (which supports both the syntax
and `Symbol.dispose`):

```js
{
  using broker = new SerengetiBroker({ port: 1883 }); // Node 24+
  // ...
}
```

On Node 18–22 use `try/finally` with `broker.close()`:

```js
const broker = new SerengetiBroker({ port: 1883 });
try {
  // ...
} finally {
  broker.close();
}
```

### Options

CamelCase options are converted to the shared snake_case config:

```js
const broker = new SerengetiBroker({
  host: "127.0.0.1", // "0.0.0.0" to expose on the network
  port: 0, // 0 = OS-assigned free port
  authFile: "./auth.json", // optional auth + ACL file
  storagePath: "./retained.redb",
  workerThreads: 2,
  maxReadBufferSize: 10 * 1024 * 1024,
});
```

Supported options: `host`, `port`, `authFile`, `storagePath`, `bufferSize`, `socketBacklog`, `maxReadBufferSize`, `maxRetainedBufferSize`, `maxPacketErrors`, `messageSendTimeout`, `workerThreads` (snake_case names are accepted too). Unknown options throw a `TypeError`.

### API

| Member                            | Description                                              |
| --------------------------------- | -------------------------------------------------------- |
| `new SerengetiBroker(options?)`   | Start a broker immediately                               |
| `SerengetiBroker.start(options?)` | Static factory returning a running broker                |
| `broker.host`                     | Configured bind host                                     |
| `broker.port`                     | Actual bound TCP port                                    |
| `broker.address`                  | `host:port` string                                       |
| `broker.running`                  | Whether the broker is running                            |
| `broker.version`                  | Native library version                                   |
| `broker.stop()`                   | Gracefully stop the broker (idempotent)                  |
| `broker.close()`                  | Stop and release native resources (`Symbol.dispose` too) |
| `findLibrary()`                   | Resolved native library path                             |
| `libraryVersion()`                | Version string from the native library                   |

TypeScript declarations are included in [`index.d.ts`](./index.d.ts).

## Example and tests

```bash
# Example (dependency-free MQTT client included for the demo)
node sdks/node/examples/pubsub.js

# Tests
node --test sdks/node/test/embed.test.js
# or inside sdks/node: npm test
```

## Wasm alternative

For sandboxed or portable hosts, the same broker also ships as a Wasm component for Wasmtime-compatible runtimes with WASI sockets; see the [Wasm SDK README](https://github.com/rodneyosodo/serengeti/blob/main/sdks/wasm/README.md).

See the [SDK overview](https://github.com/rodneyosodo/serengeti/blob/main/sdks/README.md) for shared options, the C ABI, and embedding benchmarks for the other languages.
