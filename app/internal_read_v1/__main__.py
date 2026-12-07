"""Run: python -m app.internal_read_v1 — see INTERNAL_READ_HOST / INTERNAL_READ_PORT / PORT."""

from __future__ import annotations

import os
import sys
from pathlib import Path

import uvicorn

try:
    from dotenv import load_dotenv

    load_dotenv()
except ImportError:
    pass


def _listen_host() -> str:
    # Local default: loopback only. Railway/production: set INTERNAL_READ_HOST=0.0.0.0
    return os.environ.get("INTERNAL_READ_HOST", "127.0.0.1")


def _listen_port() -> int:
    # Railway injects PORT; INTERNAL_READ_PORT overrides when set explicitly.
    raw = os.environ.get("INTERNAL_READ_PORT") or os.environ.get("PORT") or "8090"
    return int(raw)


def _dual_stack_socket(port: int):
    """One IPv6 socket that also accepts IPv4. asyncio sets IPV6_V6ONLY on '::' listeners,
    which serves Railway's IPv6 private network but drops its IPv4 public edge."""
    import socket

    sock = socket.socket(socket.AF_INET6, socket.SOCK_STREAM)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    sock.setsockopt(socket.IPPROTO_IPV6, socket.IPV6_V6ONLY, 0)
    sock.bind(("::", port))
    sock.listen(2048)
    sock.set_inheritable(True)
    return sock


def _preflight_cutover_check() -> None:
    """Pre-flight hook for restart-safe compact database cutover."""
    if os.environ.get("ALPHA_COMPACT_CUTOVER_ENABLED", "").lower() in ("true", "1", "yes"):
        print("[alpha-engine] ALPHA_COMPACT_CUTOVER_ENABLED is set. Initiating bootstrap pre-flight check...")
        from app.ops.compact_cutover_bootstrap import CutoverManager

        volume_dir = Path(os.environ.get("VOLUME_DIR", "/data"))
        tmp_dir = Path(os.environ.get("TMP_DIR", "/tmp"))
        candidate = os.environ.get("ALPHA_CANDIDATE_PATH")
        mgr = CutoverManager(
            volume_dir=volume_dir,
            tmp_dir=tmp_dir,
            source_candidate_path=Path(candidate) if candidate else None,
        )
        from app.ops import service_status

        db = os.environ.get("ALPHA_DB_PATH", str(volume_dir / "alpha.db"))
        service_status.preflight_started(db)
        try:
            success = mgr.run()
        except Exception as exc:  # recorded, then handled exactly like a refused pre-flight
            service_status.preflight_finished(db, ok=False, detail=f"{type(exc).__name__}: {exc}"[:500])
            raise
        if not success:
            service_status.preflight_finished(db, ok=False, detail="compact database cutover failed pre-flight verification")
            print("[alpha-engine] FATAL: Compact database cutover failed pre-flight verification. Refusing to start server.", file=sys.stderr)
            sys.exit(1)
        service_status.preflight_finished(db, ok=True)
        print("[alpha-engine] Bootstrap pre-flight check complete. Proceeding with service startup.")


def _preflight_enabled() -> bool:
    return os.environ.get("ALPHA_COMPACT_CUTOVER_ENABLED", "").lower() in ("true", "1", "yes")


if __name__ == "__main__":
    from app.ops import service_status

    host, port = _listen_host(), _listen_port()
    service_status.begin(os.environ.get("ALPHA_DB_PATH", "data/alpha.db"), preflight_enabled=_preflight_enabled())
    # Answer 503 "initializing" (not connection refused) while the database is verified and the app loads.
    responder = service_status.initializing_responder(host, port) if _preflight_enabled() else None
    try:
        _preflight_cutover_check()
        from app.internal_read_v1.app import app as _app  # import while the responder still answers
    finally:
        service_status.stop_responder(responder)
    if host == "::":
        config = uvicorn.Config(_app, host=host, port=port, factory=False)
        uvicorn.Server(config).run(sockets=[_dual_stack_socket(port)])
    else:
        uvicorn.run(_app, host=host, port=port, factory=False)
