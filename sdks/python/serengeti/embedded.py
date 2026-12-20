"""Python wrapper around the Serengeti C ABI (libserengeti)."""

from __future__ import annotations

import ctypes
import ctypes.util
import json
import os
import platform
import threading
from pathlib import Path
from typing import Any, Dict, Optional

_LIB: Optional[ctypes.CDLL] = None

_PLATFORM_LIBRARY = {
    "Linux": "libserengeti.so",
    "Darwin": "libserengeti.dylib",
    "Windows": "serengeti.dll",
}


def _library_filename() -> str:
    return _PLATFORM_LIBRARY.get(platform.system(), "libserengeti.so")


def _candidate_paths() -> list[Path]:
    name = _library_filename()
    candidates: list[Path] = []

    env_value = os.environ.get("SERENGETI_LIBRARY")
    if env_value:
        env_path = Path(env_value).expanduser()
        if env_path.is_dir():
            candidates.append(env_path / name)
        else:
            candidates.append(env_path)

    # Repository layout: <repo>/sdks/python/serengeti/embedded.py
    repo_root = Path(__file__).resolve().parents[3]
    for root in (Path.cwd(), repo_root):
        candidates.append(root / "target" / "release" / name)
        candidates.append(root / "target" / "debug" / name)

    package_dir = Path(__file__).resolve().parent
    candidates.append(package_dir / name)
    candidates.append(package_dir / "lib" / name)
    return candidates


def _configure(lib: ctypes.CDLL) -> ctypes.CDLL:
    lib.serengeti_broker_start.argtypes = [
        ctypes.c_char_p,
        ctypes.POINTER(ctypes.c_void_p),
    ]
    lib.serengeti_broker_start.restype = ctypes.c_void_p
    lib.serengeti_broker_port.argtypes = [ctypes.c_void_p]
    lib.serengeti_broker_port.restype = ctypes.c_uint16
    lib.serengeti_broker_host.argtypes = [ctypes.c_void_p]
    lib.serengeti_broker_host.restype = ctypes.c_char_p
    lib.serengeti_broker_last_error.argtypes = [ctypes.c_void_p]
    lib.serengeti_broker_last_error.restype = ctypes.c_char_p
    lib.serengeti_broker_stop.argtypes = [ctypes.c_void_p]
    lib.serengeti_broker_stop.restype = ctypes.c_int
    lib.serengeti_broker_free.argtypes = [ctypes.c_void_p]
    lib.serengeti_broker_free.restype = None
    lib.serengeti_string_free.argtypes = [ctypes.c_void_p]
    lib.serengeti_string_free.restype = None
    lib.serengeti_version.argtypes = []
    lib.serengeti_version.restype = ctypes.c_char_p
    return lib


def _load_library() -> ctypes.CDLL:
    global _LIB
    if _LIB is not None:
        return _LIB
    tried: list[str] = []
    for candidate in _candidate_paths():
        tried.append(str(candidate))
        if not candidate.exists():
            continue
        try:
            resolved = str(candidate.resolve())
            _LIB = _configure(ctypes.CDLL(resolved))
            return _LIB
        except OSError as exc:
            tried.append(f"  load error: {exc}")
    discovered = ctypes.util.find_library("serengeti")
    if discovered:
        try:
            _LIB = _configure(ctypes.CDLL(discovered))
            return _LIB
        except OSError as exc:
            tried.append(f"{discovered}: {exc}")
    raise RuntimeError(
        "Could not load the Serengeti embedded library. Build it with "
        "`cargo build --release -p serengeti-ffi` and set SERENGETI_LIBRARY "
        "to the resulting shared library. Tried:\n  " + "\n  ".join(tried)
    )


def find_library() -> str:
    """Return the path (or loader name) of the loaded Serengeti library."""
    lib = _load_library()
    return str(lib._name)


def library_version() -> str:
    """Return the version string reported by the embedded library."""
    lib = _load_library()
    value = lib.serengeti_version()
    return value.decode("utf-8") if value else ""


_CONFIG_FIELDS = {
    "host",
    "port",
    "buffer_size",
    "socket_backlog",
    "max_read_buffer_size",
    "max_retained_buffer_size",
    "max_packet_errors",
    "message_send_timeout",
    "worker_threads",
    "auth_file",
    "storage_path",
}


class SerengetiBroker:
    """A running in-process Serengeti MQTT broker.

    The broker starts in its own background runtime thread when constructed.
    Pass ``port=0`` (the default) to let the OS choose a free port; read the
    real port from :attr:`port`. Use the instance as a context manager or
    call :meth:`close` / :meth:`stop`.
    """

    def __init__(
        self,
        *,
        host: str = "127.0.0.1",
        port: int = 0,
        auth_file: Optional[str] = None,
        storage_path: Optional[str] = None,
        buffer_size: Optional[int] = None,
        socket_backlog: Optional[int] = None,
        max_read_buffer_size: Optional[int] = None,
        max_retained_buffer_size: Optional[int] = None,
        max_packet_errors: Optional[int] = None,
        message_send_timeout: Optional[int] = None,
        worker_threads: Optional[int] = None,
        config: Optional[Dict[str, Any]] = None,
    ) -> None:
        payload: Dict[str, Any] = {"host": host, "port": port}
        if config:
            unknown = set(config) - _CONFIG_FIELDS
            if unknown:
                raise ValueError(f"unknown config fields: {sorted(unknown)}")
            payload.update(config)
        optional = {
            "auth_file": auth_file,
            "storage_path": storage_path,
            "buffer_size": buffer_size,
            "socket_backlog": socket_backlog,
            "max_read_buffer_size": max_read_buffer_size,
            "max_retained_buffer_size": max_retained_buffer_size,
            "max_packet_errors": max_packet_errors,
            "message_send_timeout": message_send_timeout,
            "worker_threads": worker_threads,
        }
        for key, value in optional.items():
            if value is not None:
                payload[key] = value

        self._lib = _load_library()
        self._lock = threading.RLock()
        self._handle: Optional[int] = None
        self._host = str(payload.get("host", host))
        self._running = False
        self._start(payload)

    def _start(self, payload: Dict[str, Any]) -> None:
        raw = json.dumps(payload).encode("utf-8")
        with self._lock:
            error = ctypes.c_void_p()
            handle = self._lib.serengeti_broker_start(raw, ctypes.byref(error))
            if not handle:
                message = "failed to start embedded broker"
                if error.value:
                    message = ctypes.string_at(error.value).decode("utf-8", "replace")
                    self._lib.serengeti_string_free(error.value)
                raise RuntimeError(message)
            self._handle = handle
            self._running = True

    @classmethod
    def start(cls, **kwargs: Any) -> "SerengetiBroker":
        """Start a broker; equivalent to constructing ``SerengetiBroker(**kwargs)``."""
        return cls(**kwargs)

    @property
    def host(self) -> str:
        """The configured bind host."""
        return self._host

    @property
    def port(self) -> int:
        """The actual bound TCP port (resolved when port=0 was requested)."""
        with self._lock:
            if not self._handle:
                raise RuntimeError("broker handle is closed")
            return int(self._lib.serengeti_broker_port(self._handle))

    @property
    def address(self) -> tuple[str, int]:
        """``(host, port)`` pair suitable for MQTT client ``connect`` calls."""
        return self.host, self.port

    @property
    def running(self) -> bool:
        return self._running

    def stop(self) -> None:
        """Gracefully stop the broker. Idempotent."""
        with self._lock:
            if not self._handle or not self._running:
                return
            rc = self._lib.serengeti_broker_stop(self._handle)
            self._running = False
            if rc != 0:
                message = self._lib.serengeti_broker_last_error(self._handle)
                text = (
                    message.decode("utf-8", "replace")
                    if message
                    else "unknown error"
                )
                raise RuntimeError(f"failed to stop broker: {text}")

    def close(self) -> None:
        """Stop the broker and release its native handle. Idempotent."""
        with self._lock:
            if not self._handle:
                return
            handle, self._handle = self._handle, None
            self._running = False
            self._lib.serengeti_broker_free(handle)

    def __enter__(self) -> "SerengetiBroker":
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.close()

    def __del__(self) -> None:
        try:
            self.close()
        except Exception:
            pass

    def __repr__(self) -> str:
        with self._lock:
            if self._handle:
                return f"SerengetiBroker(host={self.host!r}, port={self.port})"
            return "SerengetiBroker(closed)"
