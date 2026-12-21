#!/usr/bin/env bash
# End-to-end Wasm smoke test for Serengeti.
#
# Builds the broker for wasm32-wasip2 (and wasm32-wasip1), then:
#   1. runs the in-process `--self-test` under Wasmtime with no
#      network permission (codec + routing + retained storage),
#   2. starts the full broker under Wasmtime with inherited
#      networking (`-S inherit-network -S tcp`) and drives real
#      MQTT 3.1.1/5.0 traffic at it with tests/wasm-mqtt-smoke.py,
#   3. runs the wasip1 build's `--self-test` under Wasmtime, and
#      under Wasmer when Wasmer is installed (Wasmer currently
#      rejects wasip2 components and its wasip1 sockets do not
#      support listening; see docs/content/docs/wasm.mdx).
#
# Environment knobs:
#   WASM_PROFILE   cargo profile: release | debug | dev (default: release;
#                  dev is an alias for debug, Cargo's directory name)
#   WASM_SMOKE_PORT broker port     (default: 11899)
#   SERENGETI_WASM prebuilt .wasm   (default: build into target/)
#   SKIP_WASMER=1  skip the Wasmer section even if installed
set -euo pipefail

cd "$(dirname "$0")/.."

PROFILE="${WASM_PROFILE:-release}"
TARGET="${WASM_TARGET:-wasm32-wasip2}"
PORT="${WASM_SMOKE_PORT:-11899}"
WASMTIME="${WASMTIME:-wasmtime}"

fail() { echo "wasm-smoke: FAIL: $*" >&2; exit 1; }

# Map the requested profile to a Cargo flag and to the directory
# Cargo actually writes artifacts into (dev profile -> debug/ dir;
# there is no `--dev` flag).
case "$PROFILE" in
  release)
    PROFILE_FLAG="--release"
    PROFILE_DIR="release"
    ;;
  debug | dev)
    PROFILE_FLAG=""
    PROFILE_DIR="debug"
    ;;
  *)
    fail "WASM_PROFILE='$PROFILE' not supported (accepted values: release, debug, dev)"
    ;;
esac

command -v "$WASMTIME" >/dev/null 2>&1 || fail "wasmtime not found (set WASMTIME=... or install Wasmtime)"

if [ -n "${SERENGETI_WASM:-}" ]; then
  WASM="$SERENGETI_WASM"
  [ -f "$WASM" ] || fail "SERENGETI_WASM=$WASM does not exist"
  echo "==> using prebuilt $WASM"
else
  echo "==> cargo build -p serengeti --bin serengeti --target $TARGET $PROFILE_FLAG"
  cargo build -p serengeti --bin serengeti --target "$TARGET" $PROFILE_FLAG --locked
  WASM="target/$TARGET/$PROFILE_DIR/serengeti.wasm"
fi
[ -f "$WASM" ] || fail "wasm binary not found at $WASM"
ls -lh "$WASM"

echo "==> [1/4] wasmtime --self-test (no network flags)"
"$WASMTIME" run "$WASM" --self-test | tee /tmp/serengeti-wasm-selftest.log
grep -q "serengeti self-test passed" /tmp/serengeti-wasm-selftest.log \
  || fail "wasmtime self-test did not pass"

BROKER_LOG="$(mktemp)"
echo "==> [2/4] wasmtime broker on 127.0.0.1:$PORT + MQTT smoke client"
"$WASMTIME" run -S inherit-network -S tcp "$WASM" \
  --host 127.0.0.1 --port "$PORT" --storage memory >"$BROKER_LOG" 2>&1 &
BROKER_PID=$!
cleanup() {
  kill "$BROKER_PID" 2>/dev/null || true
  wait "$BROKER_PID" 2>/dev/null || true
}
trap cleanup EXIT

# The launched broker must own the listener: a connect probe alone
# would also succeed against some other process already on $PORT
# while our broker died on bind. Require the child alive before
# accepting readiness, and fail if it never becomes ready.
READY=0
for _ in $(seq 1 50); do
  kill -0 "$BROKER_PID" 2>/dev/null \
    || { cat "$BROKER_LOG"; fail "broker exited before becoming ready (see log above)"; }
  if python3 -c "
import socket,sys
s=socket.socket()
sys.exit(0 if s.connect_ex(('127.0.0.1', $PORT)) == 0 else 1)
" 2>/dev/null; then
    READY=1
    break
  fi
  sleep 0.2
done
[ "$READY" = "1" ] || { cat "$BROKER_LOG"; fail "broker did not listen on port $PORT within 10s"; }
kill -0 "$BROKER_PID" 2>/dev/null \
  || { cat "$BROKER_LOG"; fail "broker exited right after readiness (another process may own port $PORT)"; }

python3 tests/wasm-mqtt-smoke.py "$PORT" || { cat "$BROKER_LOG"; fail "MQTT smoke client failed"; }
kill -0 "$BROKER_PID" 2>/dev/null \
  || { cat "$BROKER_LOG"; fail "broker exited during the MQTT smoke test"; }
cleanup
trap - EXIT
print_log_tail=$(tail -5 "$BROKER_LOG" || true)
echo "--- broker log (tail) ---"
echo "$print_log_tail"

echo "==> [3/4] wasip1 self-test under wasmtime"
cargo build -p serengeti --bin serengeti --target wasm32-wasip1 $PROFILE_FLAG --locked
WASM1="target/wasm32-wasip1/$PROFILE_DIR/serengeti.wasm"
"$WASMTIME" run "$WASM1" --self-test | tee /tmp/serengeti-wasm1-selftest.log
grep -q "serengeti self-test passed" /tmp/serengeti-wasm1-selftest.log \
  || fail "wasmtime wasip1 self-test did not pass"

echo "==> [4/4] wasip1 self-test under wasmer (if installed)"
if [ "${SKIP_WASMER:-}" = "1" ]; then
  echo "SKIP_WASMER=1: skipping"
elif command -v wasmer >/dev/null 2>&1; then
  wasmer run "$WASM1" -- --self-test | tee /tmp/serengeti-wasmer-selftest.log
  grep -q "serengeti self-test passed" /tmp/serengeti-wasmer-selftest.log \
    || fail "wasmer wasip1 self-test did not pass"
else
  echo "wasmer not installed: skipping (Wasmtime coverage above is the required gate)"
fi

echo "wasm-smoke: PASS"
