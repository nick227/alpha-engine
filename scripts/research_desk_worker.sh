#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
ENV_FILE="${RESEARCH_WORKER_ENV:-$HOME/.local/state/research-rehearsal/worker.env}"
set -a
# shellcheck disable=SC1090
source "$ENV_FILE"
set +a
cd "$ROOT"
exec "$ROOT/.venv/bin/python" -m app.research.desk_worker
