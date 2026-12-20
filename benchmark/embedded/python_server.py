#!/usr/bin/env python3
"""Run an embedded Serengeti broker (Python SDK) for benchmark/compare.sh."""

import argparse
import os
import signal
import sys
import threading
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO / "sdks" / "python"))

from serengeti import SerengetiBroker  # noqa: E402


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, required=True)
    args = parser.parse_args()

    stop = threading.Event()
    signal.signal(signal.SIGTERM, lambda *_: stop.set())
    signal.signal(signal.SIGINT, lambda *_: stop.set())

    broker = SerengetiBroker(host=args.host, port=args.port)
    print(f"listening {broker.address}", flush=True)
    try:
        stop.wait()
    finally:
        broker.close()


if __name__ == "__main__":
    main()
