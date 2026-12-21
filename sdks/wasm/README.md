# Serengeti Wasm embedding

Serengeti also builds for WebAssembly and can be embedded in hosts that provide a Wasmtime-compatible component runtime with WASI sockets. This is an alternative to the native FFI SDKs when you need portability or sandboxing rather than a directly loaded native library.

|            | Native FFI SDKs (Python, Node, Java, C#, Go, C/C++) | Wasm component                                              |
| ---------- | --------------------------------------------------- | ----------------------------------------------------------- |
| Loading    | `libserengeti.so`/`.dylib`/`.dll` in-process        | `serengeti.wasm` under a Wasmtime host/runtime              |
| Sandboxing | OS process permissions                              | Wasm runtime sandbox + explicit network capability          |
| Storage    | memory or Redb (`storage_path`)                     | in-memory only                                              |
| Startup    | direct library call                                 | runtime instantiation/JIT (AOT caching possible)            |
| Networking | native sockets                                      | WASI sockets supplied by the host (`inherit-network`/`tcp`) |

## Build

```bash
rustup target add wasm32-wasip2
cargo build --release -p serengeti --bin serengeti --target wasm32-wasip2
# -> target/wasm32-wasip2/release/serengeti.wasm (~1.5 MiB)
```

The `wasm32-wasip1` core-module build also compiles (`cargo build --release -p serengeti --bin serengeti --target wasm32-wasip1`), but the networked broker target is `wasm32-wasip2`.

## Run with Wasmtime

The Wasm component is a WASI command that parses the usual Serengeti CLI flags. Embedding it means instantiating it in a host with WASI network sockets enabled and passing the broker arguments. The easiest way to try it is the Wasmtime CLI:

```bash
wasmtime run -S inherit-network -S tcp \
  target/wasm32-wasip2/release/serengeti.wasm \
  --host 127.0.0.1 --port 1883 --storage memory
```

Connect any MQTT 3.1.1 / 5.0 client to `127.0.0.1:1883`. With a fixed explicit port it is ready once the broker logs `MQTT Broker listening on ...`.

To use it from a host application, configure the host's Wasmtime/WASI runtime with network socket capability (equivalent to `-S inherit-network -S tcp`), pass argv `["serengeti", "--host", "127.0.0.1", "--port", "1883", "--storage", "memory"]` (including the program name as argv[0]), and invoke the component's `wasi:cli/run.run` command entrypoint through the host's component-command API (for example Wasmtime's `Command::wasi_cli_run().call_run(...)`) until the host shuts it down. If you need an OS-assigned port, pass `--port 0` and read the bound port from the broker's `MQTT Broker listening on <addr>` log line before connecting clients.

## Configuration

The same CLI flags and `SERENGETI_*` environment variables as the native binary work inside the Wasm host (set environment variables via the host runtime, e.g. `wasmtime run --env SERENGETI_LOG_LEVEL=warn ...`):

- `--host` — bind address (default `0.0.0.0`; pass `--host 127.0.0.1` for loopback-only access)
- `--port 1883` — TCP port (`0` asks the OS for a free port)
- `--enable-auth --auth-file auth.json` — authentication and ACLs (mount the file/directory into the runtime, e.g. `wasmtime run --dir . ...`)
- `--storage memory` — only in-memory retained storage is available on Wasm; `--storage redb` falls back to memory with a warning
- `--self-test` — verify codec/routing/storage without opening a socket
- `--log-level`, `--max-read-buffer-size`, `--message-send-timeout`, etc.

There is no SIGINT/SIGTERM handling inside the sandbox; stop the guest from the host. Client DISCONNECT, keep-alive expiry, and wills work normally while the guest runs. See [WebAssembly](/docs/wasm) for the full implementation details, Wasmer status, limitations, and performance notes.

## Verification

```bash
# In-process self-test, no network capability needed
wasmtime run target/wasm32-wasip2/release/serengeti.wasm --self-test

# Full smoke test: self-test, live MQTT under Wasmtime, wasip1/wasmer checks
bash tests/wasm-smoke.sh
```

## Benchmarks

The existing Wasm benchmark is part of the main comparison suite:

```bash
# Compare native Serengeti vs Wasm under Wasmtime
MESSAGES=20000 ./benchmark/wasm-compare.sh

# Run all Docker brokers including the Wasm service (port 5125)
docker compose -f benchmark/compose.yaml up -d --build
./benchmark/compare.sh
```

`benchmark/embedded-compare.sh` also adds a `wasm-sdk` row (Wasm under Wasmtime) whenever `wasmtime` and the `wasm32-wasip2` Rust target are installed, alongside the Python, Node.js, Java, Go, C#, and C embedding hosts. Set `SKIP_WASM=1` to skip it. See [`../../benchmark/README.md`](../../benchmark/README.md).
