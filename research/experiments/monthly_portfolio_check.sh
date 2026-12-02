#!/bin/sh
# Monthly portfolio-range honesty check (local research box; free data only). Extends pit.db with new sessions at
# the free Polygon pace, reruns the ticker-reuse and jump checks, rebuilds a dated dataset (last 6 months locked),
# reruns the pre-declared portfolio range check and writes a dated report. It NEVER changes the shipped calibration
# constants: those change only through the lab with a report and a PR (docs/research/2026-12-01-portfolio-range.md).
#   cron: 0 3 1 * * /path/to/alpha-engine/research/experiments/monthly_portfolio_check.sh
set -eu
ROOT=$(cd "$(dirname "$0")/../.." && pwd)
cd "$ROOT"
PY=.venv/bin/python
WH="$HOME/alpha-research/warehouse"
MONTH=$(date +%Y%m)
LOG="$WH/monthly-$MONTH.log"
REPORTS="$HOME/alpha-research/reports"
mkdir -p "$REPORTS"
exec >>"$LOG" 2>&1
echo "== $(date -u +%FT%TZ) monthly portfolio check $MONTH @ $(git rev-parse --short HEAD)"
LAST=$($PY -c "import json,subprocess,sys; from app.research import pit_data as P; c=P.connect(); print(P.status(c)['last'])")
START=$($PY -c "import datetime as d; print((d.date.fromisoformat('$LAST') + d.timedelta(days=1)).isoformat())")
END=$($PY -c "import datetime as d; print((d.date.today() - d.timedelta(days=1)).isoformat())")
$PY -W ignore -m app.research.pit_data download --start "$START" --end "$END"          # free pace (12.5 s)
FRED_API_KEY="$(grep -m1 '^FRED_API_KEY=' "$HOME/web/alpha-trading-platform/alpha-engine/.env" | cut -d= -f2- | tr -d '"'"'"' \r')" \
  $PY -W ignore -m app.research.observations load-fred --series VIXCLS VXVCLS --start 2014-01-01 | sed -E 's/api_key=[^& "]+/api_key=<redacted>/g'
$PY -W ignore -m app.research.pit_identity confirm
$PY -W ignore -m app.research.pit_identity jumps
$PY -W ignore -m app.research.pit_features build-dataset --name "pit_m$MONTH"
PYTHONPATH=. $PY -W ignore research/experiments/portfolio_range_corrections.py --dataset "pit_m$MONTH" \
  --out "$WH/portfolio_range_$MONTH.json"
PYTHONPATH=. $PY - "$WH/portfolio_range_$MONTH.json" "$REPORTS/portfolio-range-$MONTH.md" <<'PYEOF'
import json, sys
from app.research.findings import load
new = json.load(open(sys.argv[1])); shipped = (load() or {}).get("portfolio_range_corrections", {})
c, s = new["C_market"], shipped.get("C_market", {})
ok = 0.74 <= c["coverage80"] <= 0.86
lines = [f"# Portfolio range check {sys.argv[1][-11:-5]}", "",
         f"- Dataset {new['dataset']} ({new['constants']['dataset_hash']}), {new['test_dates']} test dates, holdout locked.",
         f"- Method C coverage {c['coverage80']:.1%} (shipped check: {s.get('coverage80', float('nan')):.1%}); "
         f"VIX high {c['vix_high_at_forecast']:.1%}, VIX low {c['vix_low_at_forecast']:.1%}; big-move weeks {c['big_move']:.1%}.",
         f"- Constants now z10 {new['constants']['z10']:.4f}, z90 {new['constants']['z90']:.4f} "
         f"(shipped {shipped.get('constants', {}).get('z10', float('nan')):.4f}, {shipped.get('constants', {}).get('z90', float('nan')):.4f}; "
         f"as of {shipped.get('constants', {}).get('as_of')}).",
         f"- Within 74-86%: {'yes' if ok else 'NO: review before the next release'}.",
         "", "Constants are not changed by this job. To adopt new ones, update the findings file through a lab PR with this report."]
open(sys.argv[2], "w").write("\n".join(lines) + "\n")
print("\n".join(lines))
PYEOF
echo "== done $(date -u +%FT%TZ)"
