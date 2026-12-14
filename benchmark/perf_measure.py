#!/usr/bin/env python3
"""Before/after performance harness for Serengeti (native + Wasm).

Measures, per target binary, in interleaved rounds (to cancel host
drift between runs):

  * delivery throughput: repo loadgen QoS 0 fan-out, 1 publisher ->
    10 subscribers, 64-byte payloads (same shape as the README
    benchmark table);
  * idle CPU with 200 subscribed-but-silent clients connected
    (process utime+stime delta from /proc/<pid>/stat over the hold
    window) — this is where the Wasm busy-poll transport shows up;
  * idle RSS at 200 connected clients (VmRSS).

Usage:
    python3 benchmark/perf_measure.py \
        --native OLD:/path/to/old --native NEW:/path/to/new \
        --wasm OLD:/path/to/old.wasm --wasm NEW:/path/to/new.wasm \
        --rounds 3 --messages 20000

Labels before ':' are what the summary prints. Targets run in
rotating order each round; medians are reported.
"""

import argparse
import json
import os
import socket
import statistics
import struct
import subprocess
import sys
import time

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
LOADGEN = os.path.join(REPO, "target/release/examples/loadgen")


def enc_len(n):
    out = bytearray()
    while True:
        b = n % 128
        n //= 128
        if n:
            b |= 0x80
        out.append(b)
        if not n:
            return bytes(out)


def enc_str(s):
    b = s.encode()
    return struct.pack(">H", len(b)) + b


def read_packet(s):
    first = s.recv(1)
    if not first:
        raise EOFError("eof")
    mult, length = 1, 0
    while True:
        b = s.recv(1)[0]
        length += (b & 127) * mult
        mult *= 128
        if not (b & 128):
            break
    body = b""
    while len(body) < length:
        chunk = s.recv(length - len(body))
        if not chunk:
            raise EOFError("eof mid packet")
        body += chunk
    return first[0], body


def port_occupied(port):
    s = socket.socket()
    try:
        return s.connect_ex(("127.0.0.1", port)) == 0
    finally:
        s.close()


def require_alive(proc, cmd, when):
    if proc.poll() is not None:
        raise RuntimeError(
            f"broker exited {when} rc={proc.returncode} "
            f"(another process may own the port): {cmd}"
        )


def start_broker(cmd, port):
    # Reject an already-occupied port up front: otherwise the
    # readiness probe below can succeed against a foreign broker
    # while the selected binary dies on bind, and the workload
    # would silently measure the wrong process.
    if port_occupied(port):
        raise RuntimeError(f"port {port} already occupied before launching: {cmd}")
    proc = subprocess.Popen(
        cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, cwd=REPO
    )
    deadline = time.time() + 30
    while time.time() < deadline:
        require_alive(proc, cmd, "before readiness")
        if port_occupied(port):
            # The child may have died on bind just after a foreign
            # listener answered; re-verify ownership before trusting it.
            require_alive(proc, cmd, "right after readiness")
            return proc
        time.sleep(0.1)
    proc.kill()
    raise RuntimeError(f"broker did not listen on {port}: {cmd}")


def stop_broker(proc):
    proc.terminate()
    try:
        proc.wait(timeout=5)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait(timeout=5)


def cpu_jiffies(pid):
    with open(f"/proc/{pid}/stat") as f:
        fields = f.read().rsplit(")", 1)[1].split()
    utime, stime = int(fields[11]), int(fields[12])
    return utime + stime


def rss_kib(pid):
    with open(f"/proc/{pid}/status") as f:
        for line in f:
            if line.startswith("VmRSS:"):
                return int(line.split()[1])
    raise RuntimeError("no VmRSS")


def run_throughput(cmd_prefix, port, messages):
    proc = start_broker(cmd_prefix + ["--host", "127.0.0.1", "--port", str(port), "--storage", "memory"], port)
    try:
        out = subprocess.run(
            [
                LOADGEN, "throughput",
                "--host", "127.0.0.1", "--port", str(port),
                "--publishers", "1", "--subscribers", "10",
                "--messages", str(messages), "--payload", "64",
            ],
            capture_output=True, text=True, timeout=300, cwd=REPO,
        ).stdout
        result = [l for l in out.splitlines() if l.startswith("RESULT")]
        if not result:
            raise RuntimeError(f"loadgen produced no RESULT: {out!r}")
        kv = dict(
            part.split("=", 1) for part in result[-1].split()[1:] if "=" in part
        )
        require_alive(proc, cmd_prefix, "during the throughput workload")
        return {
            "delivery_msg_per_sec": float(kv["delivery_msg_per_sec"]),
            "published": int(kv["published"]),
            "delivered": int(kv["delivered"]),
        }
    finally:
        stop_broker(proc)


def run_idle(cmd_prefix, port, clients, hold_seconds):
    proc = start_broker(cmd_prefix + ["--host", "127.0.0.1", "--port", str(port), "--storage", "memory"], port)
    socks = []
    try:
        for i in range(clients):
            s = socket.create_connection(("127.0.0.1", port), timeout=10)
            # keepalive=0 disables the broker keepalive deadline, so
            # silent clients stay connected for any --idle-seconds
            # window (60s would expire them at ~90s and skew CPU/RSS).
            body = b"\x00\x04MQTT" + bytes([4, 0x02]) + struct.pack(">H", 0)
            pkt = bytes([0x10]) + enc_len(len(body) + len(enc_str(f"idle-{i}"))) + body + enc_str(f"idle-{i}")
            s.sendall(pkt)
            t, _ = read_packet(s)
            assert t >> 4 == 2, f"CONNACK type {t:#x}"
            sub_body = struct.pack(">H", i + 1) + enc_str("idle/topic") + bytes([0])
            s.sendall(bytes([0x82]) + enc_len(len(sub_body)) + sub_body)
            t, _ = read_packet(s)
            assert t >> 4 == 9, f"SUBACK type {t:#x}"
            socks.append(s)

        # Let sessions settle into their idle state.
        time.sleep(1.0)
        rss = rss_kib(proc.pid)
        c0 = cpu_jiffies(proc.pid)
        t0 = time.monotonic()
        time.sleep(hold_seconds)
        c1 = cpu_jiffies(proc.pid)
        t1 = time.monotonic()
        hz = os.sysconf("SC_CLK_TCK")
        cpu_pct = (c1 - c0) / hz / (t1 - t0) * 100.0
        require_alive(proc, cmd_prefix, "during the idle workload")
        return {"idle_cpu_pct": round(cpu_pct, 3), "idle_rss_kib": rss, "clients": clients}
    finally:
        for s in socks:
            s.close()
        stop_broker(proc)


def median_runs(runs, key):
    return statistics.median(r[key] for r in runs)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--native", action="append", default=[], metavar="LABEL:PATH")
    ap.add_argument("--wasm", action="append", default=[], metavar="LABEL:PATH")
    ap.add_argument("--rounds", type=int, default=3)
    ap.add_argument("--messages", type=int, default=20000)
    ap.add_argument("--idle-clients", type=int, default=200)
    ap.add_argument("--idle-seconds", type=float, default=8.0)
    ap.add_argument("--base-port", type=int, default=12100)
    args = ap.parse_args()

    targets = []  # (label, kind, prefix-command)
    for spec in args.native:
        label, path = spec.split(":", 1)
        targets.append((f"native:{label}", "native", [path]))
    for spec in args.wasm:
        label, path = spec.split(":", 1)
        targets.append((f"wasm:{label}", "wasm", ["wasmtime", "run", "-S", "inherit-network", "-S", "tcp", path]))
    if not targets:
        ap.error("give at least one --native/--wasm target")

    results = {label: {"throughput": [], "idle": []} for label, _, _ in targets}
    port = args.base_port
    for rnd in range(args.rounds):
        order = targets[rnd % len(targets):] + targets[: rnd % len(targets)]
        for label, _kind, prefix in order:
            port += 1
            tp = run_throughput(prefix, port, args.messages)
            results[label]["throughput"].append(tp)
            print(f"round {rnd+1} {label}: delivery={tp['delivery_msg_per_sec']:.0f} msg/s delivered={tp['delivered']}/{tp['published']*10}", flush=True)
            port += 1
            idle = run_idle(prefix, port, args.idle_clients, args.idle_seconds)
            results[label]["idle"].append(idle)
            print(f"round {rnd+1} {label}: idle_cpu={idle['idle_cpu_pct']}% rss={idle['idle_rss_kib']} KiB @ {args.idle_clients} clients", flush=True)

    print("\n== summary (medians) ==")
    summary = {}
    for label, _kind, prefix in targets:
        tp = results[label]["throughput"]
        idle = results[label]["idle"]
        summary[label] = {
            "delivery_msg_per_sec_median": median_runs(tp, "delivery_msg_per_sec"),
            "idle_cpu_pct_median": median_runs(idle, "idle_cpu_pct"),
            "idle_rss_kib_median": median_runs(idle, "idle_rss_kib"),
            "binary_size_bytes": os.path.getsize(prefix[-1]) if _kind == "native" else os.path.getsize(prefix[-1]),
        }
        s = summary[label]
        print(
            f"{label}: delivery={s['delivery_msg_per_sec_median']:.0f} msg/s "
            f"idle_cpu={s['idle_cpu_pct_median']}% idle_rss={s['idle_rss_kib_median']/1024:.1f} MiB "
            f"size={s['binary_size_bytes']/1024:.0f} KiB"
        )
    print("\nJSON:" + json.dumps(summary))


if __name__ == "__main__":
    main()
