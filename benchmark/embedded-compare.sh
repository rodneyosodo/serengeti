#!/usr/bin/env bash
# Compare Serengeti embedded in each language SDK using the same
# dependency-free load generator and metrics as benchmark/compare.sh:
# throughput (1->10 and 4->10 subscribers), connection rate, idle RSS,
# RSS per connection, and retained-message RSS delta.
#
# Runs native host processes (no Docker) so the memory numbers include
# each language runtime plus the in-process broker:
#   python-sdk, node-sdk, java-sdk, dotnet-sdk, go-sdk, c-sdk
# and, when wasmtime + the wasm32-wasip2 rustup target are available,
#   wasm-sdk (the WebAssembly component embedded under Wasmtime)
#
# Usage:
#   ./benchmark/embedded-compare.sh
#
# Environment:
#   MESSAGES            messages per publisher throughput run (default 50000)
#   RUNS                throughput repetitions, median reported (default 3)
#   CONNECTIONS         idle connections for the memory test (default 1000)
#   RETAINED_MESSAGES   retained messages for the retained-memory test (default 20000)
#   BASE_PORT           first of seven consecutive ports (default 5140)
#   DOTNET              path to the dotnet executable (default: dotnet on PATH)
#   SKIP_CSHARP=1       skip the .NET SDK benchmark
#   SKIP_WASM=1         skip the Wasm/Wasmtime benchmark
#   SERENGETI_EMBEDDED_BENCH_DIR  scratch/log directory (default /tmp/serengeti-embedded-bench)

set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

MESSAGES="${MESSAGES:-50000}"
RUNS="${RUNS:-3}"
CONNECTIONS="${CONNECTIONS:-1000}"
RETAINED_MESSAGES="${RETAINED_MESSAGES:-20000}"
BASE_PORT="${BASE_PORT:-5140}"
WORK="${SERENGETI_EMBEDDED_BENCH_DIR:-/tmp/serengeti-embedded-bench}"

rm -rf "$WORK"
mkdir -p "$WORK"
WORK="$(cd "$WORK" && pwd)"

case "$(uname -s)" in
Darwin) LIB_NAME="libserengeti.dylib" ;;
MINGW* | MSYS* | CYGWIN*) LIB_NAME="serengeti.dll" ;;
*) LIB_NAME="libserengeti.so" ;;
esac
LIB_DIR="$ROOT/target/release"
export SERENGETI_LIBRARY="$LIB_DIR/$LIB_NAME"

echo "==> building FFI library and loadgen"
cargo build --release --locked -p serengeti-ffi
cargo build --release --locked -p serengeti --example loadgen
[ -f "$SERENGETI_LIBRARY" ] || {
    echo "missing $SERENGETI_LIBRARY" >&2
    exit 1
}

echo "==> building language embedding servers in $WORK"
node sdks/node/scripts/build-addon.js >/dev/null

javac -d "$WORK/java" \
    sdks/java/src/main/java/io/serengeti/SerengetiBroker.java \
    benchmark/embedded/EmbeddedBenchServer.java

(
    cd sdks/go
    export CGO_LDFLAGS="-L$LIB_DIR -Wl,-rpath,$LIB_DIR"
    go build -o "$WORK/serengeti-go-server" ./cmd/embed-server
)

cc -std=c11 -Wall -Wextra -Werror -Isdks/c/include benchmark/embedded/c_server.c \
    -L"$LIB_DIR" -lserengeti -Wl,-rpath,"$LIB_DIR" -o "$WORK/serengeti-c-server"

WASM_ENABLED=0
WASM_BROKER="$ROOT/target/wasm32-wasip2/release/serengeti.wasm"
if [ "${SKIP_WASM:-0}" = "1" ]; then
    echo "SKIP_WASM=1: skipping Wasm benchmark"
elif ! command -v wasmtime >/dev/null 2>&1; then
    echo "wasmtime not installed: skipping Wasm benchmark"
elif command -v rustup >/dev/null 2>&1 &&
    ! rustup target list --installed 2>/dev/null | grep -qx wasm32-wasip2; then
    echo "wasm32-wasip2 rustup target not installed: skipping Wasm benchmark"
else
    cargo build --release --locked -p serengeti --bin serengeti --target wasm32-wasip2
    if [ -f "$WASM_BROKER" ]; then
        WASM_ENABLED=1
    else
        echo "missing $WASM_BROKER: skipping Wasm benchmark" >&2
    fi
fi

DOTNET_BIN=""
if [ "${SKIP_CSHARP:-0}" != "1" ]; then
    DOTNET_BIN="${DOTNET:-dotnet}"
    if ! command -v "$DOTNET_BIN" >/dev/null 2>&1; then
        echo "dotnet not found (set DOTNET=/path/to/dotnet or SKIP_CSHARP=1)" >&2
        exit 1
    fi
    if [ -n "${DOTNET:-}" ]; then
        export DOTNET_ROOT="${DOTNET_ROOT:-$(dirname "$DOTNET")}"
    fi
    DOTNET_CLI_TELEMETRY_OPTOUT=1 DOTNET_NOLOGO=1 DOTNET_SKIP_FIRST_TIME_EXPERIENCE=1 \
        "$DOTNET_BIN" build benchmark/embedded/csharp/BenchServer/BenchServer.csproj \
        -c Release -o "$WORK/csharp" --nologo -v:q
fi

port_occupied() {
    python3 -c "
import socket,sys
s=socket.socket()
sys.exit(0 if s.connect_ex(('127.0.0.1', $1)) == 0 else 1)
" 2>/dev/null
}

declare -a PIDS=()
cleanup() {
    if [ "${#PIDS[@]}" -gt 0 ]; then
        for pid in "${PIDS[@]}"; do
            kill -TERM "$pid" 2>/dev/null || true
        done
        for pid in "${PIDS[@]}"; do
            wait "$pid" 2>/dev/null || true
        done
    fi
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

start_embedded() {
    local name=$1 port=$2
    shift 2
    if port_occupied "$port"; then
        echo "embedded-compare: FAIL: port $port already occupied (for $name)" >&2
        exit 1
    fi
    local log="$WORK/$name.log"
    "$@" >"$log" 2>&1 &
    local pid=$!
    PIDS+=("$pid")
    echo "$pid" >"$WORK/$name.pid"

    local ready=0
    for _ in $(seq 1 300); do
        if ! kill -0 "$pid" 2>/dev/null; then
            echo "embedded-compare: FAIL: $name exited before readiness:" >&2
            cat "$log" >&2
            exit 1
        fi
        if port_occupied "$port"; then
            ready=1
            break
        fi
        sleep 0.1
    done
    if [ "$ready" != "1" ]; then
        echo "embedded-compare: FAIL: $name did not listen on $port:" >&2
        cat "$log" >&2
        exit 1
    fi
    kill -0 "$pid" 2>/dev/null || {
        echo "embedded-compare: FAIL: $name exited right after readiness:" >&2
        cat "$log" >&2
        exit 1
    }
    echo "started $name on 127.0.0.1:$port (pid $pid)"
}

PY_PORT=$((BASE_PORT + 0))
NODE_PORT=$((BASE_PORT + 1))
JAVA_PORT=$((BASE_PORT + 2))
GO_PORT=$((BASE_PORT + 3))
C_PORT=$((BASE_PORT + 4))
DOTNET_PORT=$((BASE_PORT + 5))
WASM_PORT=$((BASE_PORT + 6))

start_embedded python-sdk "$PY_PORT" \
    env PYTHONPATH="$ROOT/sdks/python" python3 benchmark/embedded/python_server.py \
    --host 127.0.0.1 --port "$PY_PORT"
start_embedded node-sdk "$NODE_PORT" \
    node benchmark/embedded/node_server.js --host 127.0.0.1 --port "$NODE_PORT"
start_embedded java-sdk "$JAVA_PORT" \
    java --enable-native-access=ALL-UNNAMED -cp "$WORK/java" EmbeddedBenchServer \
    --host 127.0.0.1 --port "$JAVA_PORT"
start_embedded go-sdk "$GO_PORT" \
    "$WORK/serengeti-go-server" --host 127.0.0.1 --port "$GO_PORT"
start_embedded c-sdk "$C_PORT" \
    "$WORK/serengeti-c-server" --host 127.0.0.1 --port "$C_PORT"
if [ "${SKIP_CSHARP:-0}" != "1" ]; then
    start_embedded dotnet-sdk "$DOTNET_PORT" \
        "$DOTNET_BIN" "$WORK/csharp/BenchServer.dll" --host 127.0.0.1 --port "$DOTNET_PORT"
fi
if [ "$WASM_ENABLED" = "1" ]; then
    start_embedded wasm-sdk "$WASM_PORT" \
        wasmtime run -S inherit-network -S tcp "$WASM_BROKER" \
        --host 127.0.0.1 --port "$WASM_PORT" --storage memory
fi

TARGETS=(
    "python-sdk:$PY_PORT:pid:$WORK/python-sdk.pid"
    "node-sdk:$NODE_PORT:pid:$WORK/node-sdk.pid"
    "java-sdk:$JAVA_PORT:pid:$WORK/java-sdk.pid"
    "go-sdk:$GO_PORT:pid:$WORK/go-sdk.pid"
    "c-sdk:$C_PORT:pid:$WORK/c-sdk.pid"
)
if [ "${SKIP_CSHARP:-0}" != "1" ]; then
    TARGETS+=("dotnet-sdk:$DOTNET_PORT:pid:$WORK/dotnet-sdk.pid")
fi
if [ "$WASM_ENABLED" = "1" ]; then
    TARGETS+=("wasm-sdk:$WASM_PORT:pid:$WORK/wasm-sdk.pid")
fi

echo "==> running benchmark/compare.sh (messages=$MESSAGES runs=$RUNS connections=$CONNECTIONS retained=$RETAINED_MESSAGES)"
MESSAGES="$MESSAGES" RUNS="$RUNS" CONNECTIONS="$CONNECTIONS" \
    RETAINED_MESSAGES="$RETAINED_MESSAGES" \
    bash benchmark/compare.sh "${TARGETS[@]}"
