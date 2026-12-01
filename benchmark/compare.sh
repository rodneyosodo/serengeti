#!/usr/bin/env bash
# Compare Serengeti against other MQTT brokers on throughput, connection rate
# and resident memory using the dependency-free load generator in
# examples/loadgen.rs.
#
# Usage:
#   ./benchmark/compare.sh [name:port[:container] ...]
#
# Examples:
#   # Native processes on the host
#   ./benchmark/compare.sh serengeti:5100 mosquitto:5104
#
#   # Docker containers (RSS is read from the broker process inside the
#   # container, not from `docker stats`, so container runtime overhead is not
#   # counted)
#   ./benchmark/compare.sh \
#       bench-serengeti:5100:bench-serengeti \
#       bench-nanomq:5101:bench-nanomq \
#       bench-mosquitto:5104:bench-mosquitto
#
# Environment:
#   LOADGEN      path to the built load generator (default target/release/examples/loadgen)
#   MESSAGES     messages per publisher throughput run (default 200000)
#   RUNS         throughput repetitions, median is reported (default 3)
#   CONNECTIONS  idle connections used for the memory test (default 1000)
#   SUBSCRIBE    when set, idle clients also subscribe to this filter
#   RETAINED_MESSAGES  retained messages used for the retained-memory test (default 20000)

set -euo pipefail

LOADGEN="${LOADGEN:-./target/release/examples/loadgen}"
MESSAGES="${MESSAGES:-200000}"
RUNS="${RUNS:-3}"
CONNECTIONS="${CONNECTIONS:-1000}"
RESULTS_DIR="${RESULTS_DIR:-/tmp/mqtt_compare_results}"
SUBSCRIBE="${SUBSCRIBE:-}"
RETAINED_MESSAGES="${RETAINED_MESSAGES:-20000}"
RETAINED_PAYLOAD="${RETAINED_PAYLOAD:-64}"

if [[ ! -x "$LOADGEN" ]]; then
  echo "load generator not found at $LOADGEN" >&2
  echo "build it with: cargo build --release --example loadgen" >&2
  exit 1
fi

if [[ $# -eq 0 ]]; then
  set -- bench-serengeti:5100:bench-serengeti \
    bench-nanomq:5101:bench-nanomq \
    bench-mosquitto:5104:bench-mosquitto \
    bench-rumqttd:5107:bench-rumqttd \
    bench-vernemq:5113:bench-vernemq \
    bench-hivemq:5118:bench-hivemq \
    bench-fluxmq:5119:bench-fluxmq
fi

mkdir -p "$RESULTS_DIR"
RAW="$RESULTS_DIR/raw.txt"
: >"$RAW"

rss_container() {
  local container=$1
  docker exec "$container" sh -c '
    for p in /proc/[0-9]*; do
      c=$(cat "$p/comm" 2>/dev/null) || continue
      case "$c" in
        serengeti|nanomq|mosquitto|rumqttd|beam.smp|java|hivemq|fluxmq)
          awk "/VmRSS/{print \$2}" "$p/status"
          exit 0
          ;;
      esac
    done
    exit 1
  ' 2>/dev/null
}

rss_native() {
  local name=$1
  local pid
  pid=$(pgrep -x "$name" | head -1 || true)
  [[ -n "$pid" ]] || return 1
  awk '/VmRSS/{print $2}' "/proc/$pid/status"
}

rss_for() {
  local name=$1 container=${2:-}
  if [[ -n "$container" ]]; then
    rss_container "$container"
  else
    rss_native "$name"
  fi
}

wait_port() {
  local port=$1
  for _ in $(seq 1 200); do
    if nc -z 127.0.0.1 "$port" 2>/dev/null; then
      return 0
    fi
    sleep 0.1
  done
  return 1
}

median() {
  printf '%s\n' "$@" | sort -n | awk '{a[NR]=$1} END {print a[int((NR+1)/2)]}'
}

declare -a NAMES PORTS THROUGHPUT_1 THROUGHPUT_4 CONN_RATE RSS_BASE RSS_IDLE PER_CONN RETAINED_DELTA

for target in "$@"; do
  IFS=':' read -r name port container <<<"$target"
  if ! wait_port "$port"; then
    echo "skipping $name: port $port is not reachable" >&2
    continue
  fi

  echo "== $name (port $port) =="
  base=$(rss_for "$name" "$container" || echo 0)

  # Idle connection memory. The load generator holds every connection open
  # for `hold-seconds`; sample after they are all established.
  mem_args=(idle --port "$port" --count "$CONNECTIONS" --hold-seconds 5)
  if [[ -n "$SUBSCRIBE" ]]; then
    mem_args+=(--subscribe "$SUBSCRIBE")
  fi
  "$LOADGEN" "${mem_args[@]}" >"$RESULTS_DIR/${name}-idle.txt" 2>&1 &
  idle_pid=$!
  sleep 3
  idle=$(rss_for "$name" "$container" || echo 0)
  wait "$idle_pid" || true

  # Retained-message memory: measure the RSS delta caused by storing a fixed
  # number of retained messages. Delta cancels out container/runtime baseline.
  sleep 1
  ret_base=$(rss_for "$name" "$container" || echo 0)
  "$LOADGEN" retained --port "$port" --count "$RETAINED_MESSAGES" \
    --payload "$RETAINED_PAYLOAD" --settle-seconds 3 >"$RESULTS_DIR/${name}-retained.txt" 2>&1 &
  ret_pid=$!
  sleep 2
  ret_after=$(rss_for "$name" "$container" || echo 0)
  wait "$ret_pid" || true
  ret_delta=$((ret_after - ret_base))

  # Publish throughput: 1 publisher -> 10 subscribers, then 4 -> 10.
  t1=()
  t4=()
  for _ in $(seq 1 "$RUNS"); do
    out=$("$LOADGEN" throughput --port "$port" --publishers 1 --subscribers 10 \
      --messages "$MESSAGES" --payload 64)
    echo "$name throughput_1p $out" >>"$RAW"
    t1+=("$(awk '{for (i = 1; i <= NF; i++) if ($i ~ /^delivery_msg_per_sec=/) {sub("delivery_msg_per_sec=", "", $i); print $i}}' <<<"$out")")

    out=$("$LOADGEN" throughput --port "$port" --publishers 4 --subscribers 10 \
      --messages "$MESSAGES" --payload 64)
    echo "$name throughput_4p $out" >>"$RAW"
    t4+=("$(awk '{for (i = 1; i <= NF; i++) if ($i ~ /^delivery_msg_per_sec=/) {sub("delivery_msg_per_sec=", "", $i); print $i}}' <<<"$out")")
  done
  m1=$(median "${t1[@]}")
  m4=$(median "${t4[@]}")

  conn_out=$("$LOADGEN" connections --port "$port" --count 2000 --threads 16)
  echo "$name connections $conn_out" >>"$RAW"
  conn=$(awk '{for (i = 1; i <= NF; i++) if ($i ~ /^conn_per_sec=/) {sub("conn_per_sec=", "", $i); print $i}}' <<<"$conn_out")

  per_conn=$(awk -v after="$idle" -v before="$base" -v n="$CONNECTIONS" \
    'BEGIN {printf "%.2f", (after - before) / n}')

  NAMES+=("$name")
  PORTS+=("$port")
  THROUGHPUT_1+=("$m1")
  THROUGHPUT_4+=("$m4")
  CONN_RATE+=("$conn")
  RSS_BASE+=("$base")
  RSS_IDLE+=("$idle")
  PER_CONN+=("$per_conn")
  RETAINED_DELTA+=("$ret_delta")
done

printf '\n'
printf '%-16s %6s %14s %14s %10s %12s %12s %18s\n' \
  "Broker" "Port" "1pub/10sub" "4pub/10sub" "Conn/s" "Idle RSS KiB" "KiB/conn" "Retained +KiB"
printf '%-16s %6s %14s %14s %10s %12s %12s %18s\n' \
  "----------------" "------" "--------------" "--------------" "----------" "------------" "------------" "------------------"
for i in "${!NAMES[@]}"; do
  printf '%-16s %6s %14s %14s %10s %12s %12s %18s\n' \
    "${NAMES[$i]}" "${PORTS[$i]}" "${THROUGHPUT_1[$i]}" "${THROUGHPUT_4[$i]}" \
    "${CONN_RATE[$i]}" "${RSS_IDLE[$i]}" "${PER_CONN[$i]}" "${RETAINED_DELTA[$i]}"
done
printf '\nRaw results: %s\n' "$RAW"
