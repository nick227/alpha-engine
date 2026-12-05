#!/usr/bin/env bash
# ==============================================================================
# Alpha Engine — Scheduled Local Commissioned Laboratory Worker
# ==============================================================================
# Claims pre-registered jobs from Alpha Engine via Ed25519-signed API, executes
# them strictly against local pre-holdout warehouse datasets (pit_v4/sandbox_v1),
# and publishes signed result summaries.
# ==============================================================================

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"
cd "$ROOT"

WAREHOUSE_DIR="${ALPHA_WAREHOUSE_DIR:-$HOME/alpha-research/warehouse}"
mkdir -p "$WAREHOUSE_DIR"

LOCK_FILE="${ALPHA_WORKER_LOCK_FILE:-$WAREHOUSE_DIR/commissioned_worker.lock}"
LOG_FILE="${ALPHA_WORKER_LOG_FILE:-$WAREHOUSE_DIR/commissioned_worker.log}"
MAX_JOBS_PER_TICK="${MAX_JOBS_PER_TICK:-5}"
DATASETS="${ALPHA_WORKER_DATASETS:-pit_v4,sandbox_v1}"

export PYTHONPATH="$ROOT${PYTHONPATH:+:$PYTHONPATH}"
export ALPHA_RESEARCH_URL="${ALPHA_RESEARCH_URL:-https://alpha-engine-staging.up.railway.app}"
export ALPHA_RESEARCH_KEY_ID="${ALPHA_RESEARCH_KEY_ID:-localhost-p0-1}"
export ALPHA_RESEARCH_KEY_FILE="${ALPHA_RESEARCH_KEY_FILE:-$HOME/.config/alpha-research/publisher_ed25519.pem}"
export ALPHA_RESEARCH_WORKER_ID="${ALPHA_RESEARCH_WORKER_ID:-local-lab-worker-$(hostname -s 2>/dev/null || echo host)}"

if [ -n "${ALPHA_WORKER_ENV_FILE:-}" ] && [ -f "$ALPHA_WORKER_ENV_FILE" ]; then
    set -a
    # shellcheck disable=SC1090
    source "$ALPHA_WORKER_ENV_FILE"
    set +a
elif [ -f "$HOME/.config/alpha-research/worker.env" ]; then
    set -a
    # shellcheck disable=SC1090
    source "$HOME/.config/alpha-research/worker.env"
    set +a
fi

if [ -n "${PYTHON:-}" ]; then
    PY_BIN="$PYTHON"
elif [ -x "$ROOT/.venv/bin/python" ]; then
    PY_BIN="$ROOT/.venv/bin/python"
elif [ -x "/home/administrator/web/alpha-trading-platform/alpha-engine/.venv/bin/python" ]; then
    PY_BIN="/home/administrator/web/alpha-trading-platform/alpha-engine/.venv/bin/python"
elif command -v python3 >/dev/null 2>&1; then
    PY_BIN="python3"
else
    echo "No python interpreter found" >&2
    exit 1
fi

if [ "${1:-}" = "--dry-run" ]; then
    echo "root=$ROOT python=$PY_BIN url=$ALPHA_RESEARCH_URL key_id=$ALPHA_RESEARCH_KEY_ID datasets=$DATASETS max_jobs=$MAX_JOBS_PER_TICK"
    exit 0
fi

if [ ! -f "$ALPHA_RESEARCH_KEY_FILE" ]; then
    echo "$(date -u +%Y-%m-%dT%H:%M:%SZ) ERROR missing key file $ALPHA_RESEARCH_KEY_FILE" >> "$LOG_FILE"
    exit 1
fi

exec 9>"$LOCK_FILE"
if command -v flock >/dev/null 2>&1; then
    if ! flock -n 9; then
        echo "$(date -u +%Y-%m-%dT%H:%M:%SZ) SKIP lock held by another worker process" >> "$LOG_FILE"
        exit 0
    fi
fi

processed=0
while [ "$processed" -lt "$MAX_JOBS_PER_TICK" ]; do
    ts="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
    out="$("$PY_BIN" -m app.research.commissioned_worker poll-once --datasets "$DATASETS" 2>&1)" || {
        echo "$ts ERROR $out" | tr '\n' ' ' >> "$LOG_FILE"
        echo "" >> "$LOG_FILE"
        echo "$out" >&2
        exit 1
    }
    compact="$(printf '%s' "$out" | tr '\n' ' ')"
    echo "$ts OK $compact" >> "$LOG_FILE"
    printf '%s\n' "$out"
    if printf '%s' "$out" | grep -q '"claimed": false'; then
        break
    fi
    processed=$((processed + 1))
done
