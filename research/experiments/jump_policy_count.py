"""Universe stock-days kept by masking unexplained same-company 3x jumps (pit_identity `mask`) versus breaking the
series at each jump (the earlier policy). Builds the universe panel twice from the same pit.db.

    PYTHONPATH=. python research/experiments/jump_policy_count.py
"""
from __future__ import annotations

import json
import sqlite3

from app.research import pit_data as P
from app.research import pit_features as F
from app.research import pit_identity as I


def main() -> int:
    conn = sqlite3.connect(f"file:{P.WAREHOUSE}?mode=ro", uri=True)
    events = conn.execute("SELECT ticker, last_old FROM pit_identity_breaks WHERE decision = 'mask'").fetchall()
    conn.close()
    masked = F.build(top=1000, warehouse=P.WAREHOUSE, out=None)
    real_splits, real_masks = I.splits, I.masks

    def as_breaks(c):
        out = {t: list(v) for t, v in real_splits(c).items()}
        for t, d in events:
            out.setdefault(t, []).append(d)
        return {t: sorted(v) for t, v in out.items()}

    I.splits, I.masks = as_breaks, (lambda c: [])
    try:
        broken = F.build(top=1000, warehouse=P.WAREHOUSE, out=None)
    finally:
        I.splits, I.masks = real_splits, real_masks
    syms = {t for t, _ in events}
    m = masked[masked.ticker.isin(syms)]
    b = broken[broken.ticker.map(I.base).isin(syms)]
    print(json.dumps({"mask_events": len(events), "symbols": len(syms),
                      "universe_rows_masking": int(len(masked)), "universe_rows_breaking": int(len(broken)),
                      "affected_symbol_rows_masking": int(len(m)), "affected_symbol_rows_breaking": int(len(b)),
                      "kept_by_masking": int(len(m) - len(b))}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
