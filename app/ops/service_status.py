"""Service lifecycle of the read API process (part of alpha-engine-session/v1).

Separates **initialization** from **failure**:

* ``initializing``: the process is up and verifying the database (cutover pre-flight) or
  loading the app. While the pre-flight runs, ``initializing_responder`` answers every request
  with ``503 {"status": "initializing", ...}`` instead of refusing the connection.
* ``ready``: the API serves requests.
* ``failed``: the pre-flight refused to start the server (the reason is kept, so it is
  visible after the next successful boot).

Every boot is appended to ``service-status.json`` beside the database (last ``KEEP`` boots).
"""
from __future__ import annotations

import json
import os
import socket
import threading
import uuid
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

KEEP = 20
_lock = threading.Lock()
BOOT: dict[str, Any] = {}


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


def status_path(db_path: str) -> Path:
    return Path(db_path).resolve().parent / "service-status.json"


def _code_sha() -> str | None:
    return os.environ.get("RAILWAY_GIT_COMMIT_SHA") or os.environ.get("GIT_COMMIT_SHA") or None


def _seconds(start: str | None, end: str | None) -> float | None:
    try:
        return round((datetime.fromisoformat(end) - datetime.fromisoformat(start)).total_seconds(), 1)  # type: ignore[arg-type]
    except (TypeError, ValueError):
        return None


def _write(db_path: str) -> None:
    if not db_path or db_path == ":memory:" or db_path.startswith("file:"):
        return  # no data volume to record on (tests, in-memory databases)
    path = status_path(db_path)
    try:
        prior = json.loads(path.read_text()) if path.is_file() else {}
    except (OSError, ValueError):
        prior = {}
    boots = [b for b in prior.get("boots", []) if b.get("boot_id") != BOOT.get("boot_id")]
    boots = ([dict(BOOT)] + boots)[:KEEP]
    tmp = path.with_suffix(".json.tmp")
    try:
        tmp.write_text(json.dumps({"boots": boots}, indent=1, default=str))
        os.replace(tmp, path)
    except OSError:
        pass  # status is best-effort; it never blocks start-up


def begin(db_path: str, *, preflight_enabled: bool) -> dict[str, Any]:
    with _lock:
        BOOT.clear()
        BOOT.update({"boot_id": f"boot_{uuid.uuid4().hex[:10]}", "code_sha": _code_sha(), "state": "initializing",
                     "phase": "preflight" if preflight_enabled else "loading", "process_started_at": _now(),
                     "preflight": {"enabled": preflight_enabled, "started_at": None, "finished_at": None,
                                   "seconds": None, "outcome": None, "detail": None},
                     "ready_at": None, "initialization_seconds": None, "failure": None})
        _write(db_path)
        return dict(BOOT)


def preflight_started(db_path: str) -> None:
    with _lock:
        BOOT["preflight"]["started_at"] = _now()
        _write(db_path)


def preflight_finished(db_path: str, *, ok: bool, detail: str | None = None) -> None:
    with _lock:
        p = BOOT["preflight"]
        p["finished_at"] = _now()
        p["seconds"] = _seconds(p["started_at"], p["finished_at"])
        p["outcome"] = "passed" if ok else "failed"
        p["detail"] = detail
        if ok:
            BOOT["phase"] = "loading"
        else:
            BOOT.update({"state": "failed", "phase": "preflight",
                         "failure": {"at": p["finished_at"], "reason": "preflight_refused_start", "detail": detail}})
        _write(db_path)


def mark_ready(db_path: str) -> None:
    with _lock:
        if not BOOT:  # started without __main__ (tests, uvicorn directly)
            BOOT.update({"boot_id": f"boot_{uuid.uuid4().hex[:10]}", "code_sha": _code_sha(),
                         "process_started_at": _now(), "preflight": {"enabled": False}, "failure": None})
        BOOT.update({"state": "ready", "phase": "serving", "ready_at": _now()})
        BOOT["initialization_seconds"] = _seconds(BOOT.get("process_started_at"), BOOT["ready_at"])
        _write(db_path)


def current() -> dict[str, Any]:
    with _lock:
        return dict(BOOT) if BOOT else {"state": "unknown"}


def history(db_path: str, limit: int = 10) -> list[dict[str, Any]]:
    try:
        return json.loads(status_path(db_path).read_text()).get("boots", [])[:limit]
    except (OSError, ValueError):
        return []


def last_failure(db_path: str) -> dict[str, Any] | None:
    """The most recent boot that refused to start, if any (visible after recovery)."""
    for b in history(db_path, KEEP):
        if b.get("state") == "failed":
            return {"boot_id": b.get("boot_id"), "code_sha": b.get("code_sha"), **(b.get("failure") or {})}
    return None


class _Handler(BaseHTTPRequestHandler):
    def _reply(self) -> None:
        b = current()
        body = json.dumps({"status": b.get("state", "initializing"), "phase": b.get("phase"),
                           "boot_id": b.get("boot_id"), "since": b.get("process_started_at"),
                           "preflight": b.get("preflight"), "failure": b.get("failure")}, default=str).encode()
        self.send_response(503)
        self.send_header("Content-Type", "application/json")
        self.send_header("Retry-After", "30")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(body)

    do_GET = do_HEAD = do_POST = _reply

    def log_message(self, *args: Any) -> None:  # keep deploy logs readable
        return


class _DualStackServer(ThreadingHTTPServer):
    address_family = socket.AF_INET6
    daemon_threads = True

    def server_bind(self) -> None:
        self.socket.setsockopt(socket.IPPROTO_IPV6, socket.IPV6_V6ONLY, 0)
        super().server_bind()


def initializing_responder(host: str, port: int) -> ThreadingHTTPServer | None:
    """Answer 503 'initializing' on the service port until the API takes over. Best-effort:
    if the port cannot be bound, start-up continues exactly as before."""
    try:
        server: ThreadingHTTPServer = (_DualStackServer(("::", port), _Handler) if host == "::"
                                       else ThreadingHTTPServer((host, port), _Handler))
    except OSError:
        return None
    threading.Thread(target=server.serve_forever, daemon=True, name="initializing_responder").start()
    return server


def stop_responder(server: ThreadingHTTPServer | None) -> None:
    if server is not None:
        server.shutdown()
        server.server_close()
