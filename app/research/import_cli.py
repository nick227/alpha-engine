"""CLI for private dataset import and lifecycle. Owner id is the local research identity."""
from __future__ import annotations

import argparse
import json
from pathlib import Path

from app.research import import_lifecycle as L


def main() -> int:
    ap = argparse.ArgumentParser(description="Private dataset import")
    sub = ap.add_subparsers(dest="cmd", required=True)
    for name in ("preview", "import", "replace"):
        p = sub.add_parser(name)
        p.add_argument("--owner", required=True)
        p.add_argument("--file", type=Path)
        p.add_argument("--paste")
        p.add_argument("--worksheet")
        p.add_argument("--format")
        if name != "preview":
            p.add_argument("--name", required=name == "import")
            p.add_argument("--dataset")
            p.add_argument("--mapping", type=Path)
            p.add_argument("--confirm", action="store_true")
            p.add_argument("--knowable")
    ls = sub.add_parser("list")
    ls.add_argument("--owner", required=True)
    for name in ("inspect", "delete"):
        p = sub.add_parser(name)
        p.add_argument("--owner", required=True)
        p.add_argument("--dataset", required=True)
    rn = sub.add_parser("rename")
    rn.add_argument("--owner", required=True)
    rn.add_argument("--dataset", required=True)
    rn.add_argument("--title", required=True)
    a = ap.parse_args()
    print(json.dumps(_run(a), indent=1, default=str))
    return 0


def _run(a) -> dict | list:
    source = a.paste if getattr(a, "paste", None) else a.file
    pasted = bool(getattr(a, "paste", None))
    if a.cmd == "preview":
        return L.preview(a.owner, source, worksheet=a.worksheet, pasted=pasted, fmt=a.format)
    if a.cmd in {"import", "replace"}:
        mapping = json.loads(a.mapping.read_text()) if a.mapping else None
        kw = dict(mapping=mapping, confirm=a.confirm, worksheet=a.worksheet, pasted=pasted,
                  fmt=a.format, knowable=a.knowable)
        if a.cmd == "replace":
            return L.replace_dataset(a.owner, a.dataset, source, **kw)
        return L.import_dataset(a.owner, source, name=a.name, **kw)
    if a.cmd == "list":
        return L.list_datasets(a.owner)
    if a.cmd == "inspect":
        return L.inspect_dataset(a.owner, a.dataset)
    if a.cmd == "rename":
        return L.rename_dataset(a.owner, a.dataset, a.title)
    return L.delete_dataset(a.owner, a.dataset)


if __name__ == "__main__":
    raise SystemExit(main())
