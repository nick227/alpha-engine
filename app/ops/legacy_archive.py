"""Restorable archive of legacy outputs' tables (P5). Copies, never deletes.

The tables of every ``legacy`` output in the inventory (``app/contracts/outputs.py``) are copied into a
standalone SQLite file with a manifest of row counts and content checksums. The source tables stay in
place, unchanged; the archive is what makes a later endpoint retirement reversible.

    python -m app.ops.legacy_archive export --db /data/alpha.db --out /data/archive
    python -m app.ops.legacy_archive verify --db /data/alpha.db --archive /data/archive/legacy-20261208.sqlite
    python -m app.ops.legacy_archive restore --db /data/alpha.db --archive ... --table ranking_snapshots

``restore`` only fills a table that is missing or empty: it never overwrites rows.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import sqlite3
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from app.contracts import outputs as O

CONTRACT = "alpha-engine-legacy-archive/v1"


def legacy_tables() -> dict[str, list[str]]:
    """Table → legacy outputs that store in it, from the inventory."""
    out: dict[str, list[str]] = {}
    for o in O.OUTPUTS:
        if o.status == "legacy":
            for t in o.storage:
                out.setdefault(t, []).append(o.output_id)
    return dict(sorted(out.items()))


def _q(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def _exists(conn: sqlite3.Connection, schema: str, table: str) -> bool:
    return conn.execute(f"SELECT 1 FROM {schema}.sqlite_master WHERE type = 'table' AND name = ?",
                        (table,)).fetchone() is not None


def table_digest(conn: sqlite3.Connection, table: str, schema: str = "main") -> dict[str, Any]:
    """Row count and an order-independent content checksum."""
    cols = [r[1] for r in conn.execute(f"PRAGMA {schema}.table_info({_q(table)})")]
    rows = conn.execute(f"SELECT * FROM {schema}.{_q(table)}").fetchall()
    h = hashlib.sha256()
    for line in sorted(json.dumps(list(r), default=str, separators=(",", ":")) for r in rows):
        h.update(line.encode("utf-8"))
        h.update(b"\n")
    return {"rows": len(rows), "columns": cols, "sha256": h.hexdigest()}


def export(db: str, out_dir: str, *, now: datetime | None = None) -> dict[str, Any]:
    now = now or datetime.now(timezone.utc)
    out = Path(out_dir)
    out.mkdir(parents=True, exist_ok=True)
    archive = out / f"legacy-{now:%Y%m%d}.sqlite"
    if archive.exists():
        raise FileExistsError(f"{archive} exists; archives are never overwritten")
    src = sqlite3.connect(f"file:{Path(db).resolve()}?mode=ro", uri=True, timeout=60)
    try:
        src.execute("ATTACH DATABASE ? AS arc", (str(archive),))
        tables: dict[str, Any] = {}
        src.execute("BEGIN")  # one read snapshot for every table
        for table, owners in legacy_tables().items():
            if not _exists(src, "main", table):
                tables[table] = {"outputs": owners, "state": "absent"}
                continue
            ddl = src.execute("SELECT sql FROM main.sqlite_master WHERE type = 'table' AND name = ?",
                              (table,)).fetchone()[0]
            # sqlite_master keeps "CREATE TABLE <name> ..." (IF NOT EXISTS is not stored).
            src.execute("CREATE TABLE arc." + ddl[len("CREATE TABLE "):])
            src.execute(f"INSERT INTO arc.{_q(table)} SELECT * FROM main.{_q(table)}")
            tables[table] = {"outputs": owners, "state": "archived", **table_digest(src, table, "main")}
        src.execute("COMMIT")
        manifest = {"contract": CONTRACT, "created_at": now.isoformat(), "source_db": str(Path(db).resolve()),
                    "archive": str(archive), "tables": tables,
                    "note": "Copies of legacy outputs' tables. Source tables were left in place, unchanged."}
        src.execute("CREATE TABLE arc.archive_manifest (contract TEXT, created_at TEXT, manifest_json TEXT)")
        src.execute("INSERT INTO arc.archive_manifest VALUES (?, ?, ?)",
                    (CONTRACT, manifest["created_at"], json.dumps(manifest, sort_keys=True)))
        src.commit()
    finally:
        src.close()
    Path(str(archive) + ".manifest.json").write_text(json.dumps(manifest, indent=2, sort_keys=True), encoding="utf-8")
    manifest["verify"] = verify(db, str(archive))
    return manifest


def _manifest(arc: sqlite3.Connection) -> dict[str, Any]:
    return json.loads(arc.execute("SELECT manifest_json FROM archive_manifest").fetchone()[0])


def verify(db: str | None, archive: str) -> dict[str, Any]:
    """Archive tables match their manifest; with ``db``, also report source drift since export."""
    arc = sqlite3.connect(f"file:{Path(archive).resolve()}?mode=ro", uri=True)
    src = sqlite3.connect(f"file:{Path(db).resolve()}?mode=ro", uri=True, timeout=60) if db else None
    try:
        m = _manifest(arc)
        result: dict[str, Any] = {"archive_ok": True, "tables": {}}
        for table, info in m["tables"].items():
            if info["state"] != "archived":
                continue
            d = table_digest(arc, table)
            ok = d["rows"] == info["rows"] and d["sha256"] == info["sha256"]
            row: dict[str, Any] = {"archive_matches_manifest": ok, "rows": d["rows"]}
            if src is not None:
                if _exists(src, "main", table):
                    s = table_digest(src, table)
                    row["source_rows"] = s["rows"]
                    row["source_unchanged"] = s["sha256"] == info["sha256"]
                else:
                    row["source_rows"] = None
            result["tables"][table] = row
            result["archive_ok"] &= ok
        return result
    finally:
        arc.close()
        if src is not None:
            src.close()


def restore(db: str, archive: str, table: str) -> dict[str, Any]:
    """Copy one archived table back into ``db`` when it is missing or empty there."""
    with sqlite3.connect(f"file:{Path(archive).resolve()}?mode=ro", uri=True) as arc:
        info = _manifest(arc)["tables"].get(table)
    if not info or info.get("state") != "archived":
        raise KeyError(f"{table} is not in this archive")
    conn = sqlite3.connect(db, timeout=60)
    try:
        conn.execute("ATTACH DATABASE ? AS arc", (f"file:{Path(archive).resolve()}?mode=ro",))
        if _exists(conn, "main", table):
            if conn.execute(f"SELECT COUNT(*) FROM main.{_q(table)}").fetchone()[0]:
                raise RuntimeError(f"{table} has rows in {db}; restore never overwrites")
        else:
            ddl = conn.execute("SELECT sql FROM arc.sqlite_master WHERE type = 'table' AND name = ?",
                               (table,)).fetchone()[0]
            conn.execute(ddl)
        conn.execute(f"INSERT INTO main.{_q(table)} SELECT * FROM arc.{_q(table)}")
        conn.commit()
        return {"table": table, "restored_rows": conn.execute(f"SELECT COUNT(*) FROM main.{_q(table)}").fetchone()[0]}
    finally:
        conn.close()


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    sub = p.add_subparsers(dest="cmd", required=True)
    e = sub.add_parser("export")
    e.add_argument("--db", required=True)
    e.add_argument("--out", required=True)
    v = sub.add_parser("verify")
    v.add_argument("--db")
    v.add_argument("--archive", required=True)
    r = sub.add_parser("restore")
    r.add_argument("--db", required=True)
    r.add_argument("--archive", required=True)
    r.add_argument("--table", required=True)
    a = p.parse_args(argv)
    if a.cmd == "export":
        res = export(a.db, a.out)
    elif a.cmd == "verify":
        res = verify(a.db, a.archive)
    else:
        res = restore(a.db, a.archive, a.table)
    print(json.dumps(res, indent=2, sort_keys=True, default=str))
    return 0 if res.get("archive_ok", True) and (res.get("verify") or {}).get("archive_ok", True) else 1


if __name__ == "__main__":
    sys.exit(main())
