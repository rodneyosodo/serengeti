# Embedded benchmark host servers

These small programs start the Serengeti broker through each language SDK and keep the process alive until SIGTERM. `../embedded-compare.sh` launches them on consecutive `127.0.0.1` ports and runs the same load generator and metrics as `../compare.sh` against each process:

| File                                          | SDK             | Process command                                                                                   |
| --------------------------------------------- | --------------- | ------------------------------------------------------------------------------------------------- |
| `python_server.py`                            | Python          | `python3 benchmark/embedded/python_server.py --host HOST --port PORT`                             |
| `node_server.js`                              | Node.js         | `node benchmark/embedded/node_server.js --host HOST --port PORT`                                  |
| `EmbeddedBenchServer.java`                    | Java            | `java --enable-native-access=ALL-UNNAMED -cp CLASSES EmbeddedBenchServer --host HOST --port PORT` |
| `csharp/BenchServer/`                         | C# / .NET       | `dotnet BenchServer.dll --host HOST --port PORT`                                                  |
| `../../sdks/go/cmd/embed-server/`             | Go              | `serengeti-go-server --host HOST --port PORT`                                                     |
| `c_server.c`                                  | C ABI           | `serengeti-c-server --host HOST --port PORT`                                                      |
| `target/wasm32-wasip2/release/serengeti.wasm` | Wasm / Wasmtime | `wasmtime run -S inherit-network -S tcp serengeti.wasm --host HOST --port PORT --storage memory`  |

`wasmtime` and the `wasm32-wasip2` target enable the optional `wasm-sdk` row; set `SKIP_WASM=1` to skip it.

Each server prints `listening <host>:<port>` once the broker is accepting.

## Run the comparison

```bash
./benchmark/embedded-compare.sh
# or from the repo root:
make embedded-bench
```

Common knobs: `MESSAGES`, `RUNS`, `CONNECTIONS`, `RETAINED_MESSAGES`, `BASE_PORT`, `DOTNET`, `SKIP_CSHARP=1`, `SKIP_WASM=1`. See [`../README.md`](../README.md#4-embedded-comparesh) for the full description and the main [README](../../README.md) for the latest measured table.
