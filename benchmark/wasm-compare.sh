#!/usr/bin/env bash
# Compare native Serengeti vs the WebAssembly (wasip2/Wasmtime) build
# with the same dependency-free load generator
# (examples/loadgen.rs): QoS 0 fan-out, 1 publisher -> 10 subscribers,
# 64-byte payloads.
#
# Usage:
#   MESSAGES=20000 ./benchmark/wasm-compare.sh
#
# Environment knobs: MESSAGES (default 20000), PAYLOAD (64),
# PUBLISHERS (1), SUBSCRIBErs via SUBSCRIBERS (10).
# Prints one RESULT line per target (from loadgen) plus binary sizes
# and a cold `--self-test` startup wall time for the Wasm build.
set -euo pipefail

cd "$(dirname "$0")/.."

MESSAGES="${MESSAGES:-20000}"
PAYLOAD="${PAYLOAD:-64}"
PUBLISHERS="${PUBLISHERS:-1}"
SUBSCRIBERS="${SUBSCRIBERS:-10}"
NATIVE_PORT="${NATIVE_PORT:-11901}"
WASM_PORT="${WASM_PORT:-11902}"

echo "==> building native (release) broker + loadgen"
cargo build --release --locked
cargo build --release --locked --example loadgen

echo "==> building wasm32-wasip2 (release)"
cargo build --release --locked --target wasm32-wasip2
WASM="target/wasm32-wasip2/release/serengeti.wasm"
ls -lh target/release/serengeti "$WASM"

echo "==> wasmtime cold --self-test startup time"
start_ns=$(date +%s%N)
wasmtime run "$WASM" --self-test >/dev/null
end_ns=$(date +%s%N)
awk -v s="$start_ns" -v e="$end_ns" 'BEGIN { printf "wasm self-test wall: %.3f s\n", (e - s) / 1e9 }'

run_case() {
  local name="$1" port="$2"; shift 2
  echo "==> [$name] broker on port $port"
  "$@" --host 127.0.0.1 --port "$port" --storage memory >/tmp/serengeti-"$name".log 2>&1 &
  local pid=$!
  trap "kill $pid 2>/dev/null || true" RETURN
  for _ in $(seq 1 100); do
    if python3 -c "
import socket,sys
s=socket.socket()
sys.exit(0 if s.connect_ex(('127.0.0.1', $port)) == 0 else 1)
" 2>/dev/null; then break; fi
    sleep 0.2
  done
  ./target/release/examples/loadgen throughput \
    --host 127.0.0.1 --port "$port" \
    --publishers "$PUBLISHERS" --subscribers "$SUBSCRIBERS" \
    --messages "$MESSAGES" --payload "$PAYLOAD" | tee /tmp/loadgen-"$name".log | grep RESULT || true
  kill "$pid" 2>/dev/null || true
  wait "$pid" 2>/dev/null || true
  trap - RETURN
}

run_case native "$NATIVE_PORT" ./target/release/serengeti
run_case wasm "$WASM_PORT" wasmtime run -S inherit-network -S tcp "$WASM"

echo "==> summary (messages=$MESSAGES payload=$PAYLOAD publishers=$PUBLISHERS subscribers=$SUBSCRIBERS)"
for name in native wasm; do
  if [ -f /tmp/loadgen-"$name".log ]; then
    echo "$name: $(cat /tmp/loadgen-"$name".log)"
  fi
done
echo "native binary: $(du -h target/release/serengeti | cut -f1) target/release/serengeti"
echo "wasm binary:   $(du -h "$WASM" | cut -f1) $WASM"
