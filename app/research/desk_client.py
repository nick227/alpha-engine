"""Outbound CadenceDesk worker client. The local Research API stays private."""
from __future__ import annotations

import json
import os
import time
import urllib.error
import urllib.request
from typing import Any

TRANSIENT = (urllib.error.URLError, TimeoutError, ConnectionError, OSError)
RETRIES = 3


def desk_url() -> str:
    return os.environ.get("CADENCE_DESK_URL", "http://127.0.0.1:3000").rstrip("/")


def worker_key() -> str:
    key = os.environ.get("RESEARCH_WORKER_KEY", "").strip()
    if not key:
        raise RuntimeError("Set RESEARCH_WORKER_KEY")
    return key


def request(method: str, path: str, body: dict[str, Any] | None = None) -> tuple[int, Any]:
    data = None if body is None else json.dumps(body).encode()
    headers = {"X-Research-Worker-Key": worker_key(), "Content-Type": "application/json"}
    req = urllib.request.Request(desk_url() + path, data=data, method=method, headers=headers)
    last: Exception | None = None
    for attempt in range(RETRIES):
        try:
            with urllib.request.urlopen(req, timeout=60) as res:
                raw = res.read()
                return res.status, json.loads(raw) if raw else None
        except urllib.error.HTTPError as err:
            raw = err.read()
            try:
                payload = json.loads(raw) if raw else {"error": err.reason}
            except json.JSONDecodeError:
                payload = {"error": raw.decode() or err.reason}
            return err.code, payload
        except TRANSIENT as err:
            last = err
            if attempt + 1 < RETRIES:
                time.sleep(1 + attempt)
    raise last
