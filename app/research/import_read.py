"""Read CSV, Excel, JSON and pasted tables without executing formulas or macros."""
from __future__ import annotations

import io
import json
import zipfile
from pathlib import Path
from typing import Any

import pandas as pd

from app.research.owner_store import MAX_BYTES, MAX_ROWS, MAX_XLSX_UNCOMPRESSED, OwnerError


class ImportError_(ValueError):
    pass


def read_source(source: Path | str | bytes, *, fmt: str | None = None, worksheet: str | None = None,
                pasted: bool = False) -> tuple[pd.DataFrame, dict[str, Any]]:
    raw, name = _bytes(source, pasted=pasted)
    if len(raw) > MAX_BYTES:
        raise ImportError_(f"file exceeds max_bytes {MAX_BYTES}")
    kind = fmt or _detect_format(name, raw, pasted=pasted)
    if kind == "xlsx":
        frame, extra = _read_xlsx(raw, worksheet)
    elif kind == "json":
        frame, extra = _read_json(raw), {}
    else:
        frame, extra = _read_csv(raw), {}
    if len(frame) > MAX_ROWS:
        raise ImportError_(f"table exceeds max_rows {MAX_ROWS}")
    meta = {"format": kind, "filename": name, "bytes": len(raw), "sha256": _sha(raw), **extra}
    return frame, meta


def list_worksheets(source: Path | str | bytes) -> list[str]:
    raw, _ = _bytes(source, pasted=False)
    _check_xlsx_zip(raw)
    book = pd.ExcelFile(io.BytesIO(raw), engine="openpyxl")
    return list(book.sheet_names)


def _bytes(source: Path | str | bytes, *, pasted: bool) -> tuple[bytes, str]:
    if isinstance(source, bytes):
        return source, "paste" if pasted else "bytes"
    if pasted:
        return str(source).encode(), "paste"
    path = Path(source)
    return path.read_bytes(), path.name


def _detect_format(name: str, raw: bytes, *, pasted: bool) -> str:
    lower = name.lower()
    if lower.endswith(".xlsx"):
        return "xlsx"
    if lower.endswith(".xlsm") or lower.endswith(".xls"):
        raise ImportError_("only .xlsx Excel files are accepted; macros are rejected")
    if lower.endswith(".json"):
        return "json"
    if pasted or lower.endswith(".csv") or lower.endswith(".txt") or lower.endswith(".tsv"):
        return "csv"
    if raw[:1] in {b"{", b"["}:
        return "json"
    return "csv"


def _read_csv(raw: bytes) -> pd.DataFrame:
    text = raw.decode("utf-8-sig")
    sep = "\t" if text.splitlines() and text.splitlines()[0].count("\t") > text.splitlines()[0].count(",") else ","
    return pd.read_csv(io.StringIO(text), sep=sep, dtype=str)


def _read_json(raw: bytes) -> pd.DataFrame:
    payload = json.loads(raw.decode("utf-8"))
    if isinstance(payload, dict) and "rows" in payload:
        payload = payload["rows"]
    if not isinstance(payload, list):
        raise ImportError_("JSON must be an array of objects or {rows: [...]}")
    return pd.DataFrame(payload).astype(str)


def _read_xlsx(raw: bytes, worksheet: str | None) -> tuple[pd.DataFrame, dict[str, Any]]:
    _check_xlsx_zip(raw)
    book = pd.ExcelFile(io.BytesIO(raw), engine="openpyxl")
    sheets = list(book.sheet_names)
    if worksheet is None and len(sheets) > 1:
        raise ImportError_("workbook has multiple worksheets; select one explicitly")
    sheet = worksheet or sheets[0]
    if sheet not in sheets:
        raise ImportError_(f"unknown worksheet {sheet}")
    _reject_formulas(raw, sheet)
    frame = pd.read_excel(book, sheet_name=sheet, dtype=str)
    return frame, {"worksheets": sheets, "worksheet": sheet}


def _check_xlsx_zip(raw: bytes) -> None:
    try:
        with zipfile.ZipFile(io.BytesIO(raw)) as zf:
            total = sum(info.file_size for info in zf.infolist())
            names = zf.namelist()
    except zipfile.BadZipFile as exc:
        raise ImportError_("Excel file is not a valid xlsx archive") from exc
    if total > MAX_XLSX_UNCOMPRESSED:
        raise ImportError_(f"decompressed Excel size exceeds {MAX_XLSX_UNCOMPRESSED}")
    if any(n.startswith("xl/vbaProject") or n.endswith(".bin") and "vba" in n.lower() for n in names):
        raise ImportError_("macros are not accepted")
    if any(n.startswith("xl/externalLinks") for n in names):
        raise ImportError_("external workbook references are not accepted")


def _reject_formulas(raw: bytes, sheet: str) -> None:
    from openpyxl import load_workbook

    wb = load_workbook(io.BytesIO(raw), read_only=True, data_only=False, keep_links=False)
    try:
        ws = wb[sheet]
        for row in ws.iter_rows():
            for cell in row:
                if cell.data_type == "f":
                    raise ImportError_("spreadsheet formulas are not executed or imported")
    finally:
        wb.close()


def _sha(raw: bytes) -> str:
    import hashlib
    return hashlib.sha256(raw).hexdigest()
