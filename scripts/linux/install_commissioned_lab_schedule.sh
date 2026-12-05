#!/usr/bin/env bash
# ==============================================================================
# Alpha Engine — Install/Inspect Local Commissioned Laboratory Worker Schedule
# ==============================================================================
# Idempotently configures a every-5-minutes cron schedule invoking
# scripts/linux/run_commissioned_lab_worker.sh while preserving existing cron jobs.
# Usage:
#   install_commissioned_lab_schedule.sh [--status | --dry-run | --uninstall]
# ==============================================================================

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
RUNNER_SCRIPT="$SCRIPT_DIR/run_commissioned_lab_worker.sh"
CRON_TAG="# ALPHA_ENGINE_COMMISSIONED_LAB_WORKER"
SCHEDULE="${ALPHA_WORKER_CRON_SCHEDULE:-*/5 * * * *}"
CRON_LINE="$SCHEDULE $RUNNER_SCRIPT >/dev/null 2>&1 $CRON_TAG"

mode="${1:-install}"

existing="$(crontab -l 2>/dev/null || true)"

if [ "$mode" = "--status" ]; then
    if printf '%s\n' "$existing" | grep -Fq "$CRON_TAG"; then
        echo "INSTALLED:"
        printf '%s\n' "$existing" | grep -F "$CRON_TAG"
        exit 0
    fi
    echo "NOT_INSTALLED"
    exit 0
fi

filtered="$(printf '%s\n' "$existing" | grep -Fv "$CRON_TAG" || true)"

if [ "$mode" = "--uninstall" ]; then
    printf '%s\n' "$filtered" | sed '/^$/N;/^\n$/D' | crontab -
    echo "Removed $CRON_TAG"
    exit 0
fi

chmod +x "$RUNNER_SCRIPT" || true
next_cron="$(printf '%s\n%s\n' "$filtered" "$CRON_LINE" | sed '/^$/N;/^\n$/D')"

if [ "$mode" = "--dry-run" ]; then
    printf '%s\n' "$next_cron"
    exit 0
fi

printf '%s\n' "$next_cron" | crontab -
echo "Installed commissioned laboratory worker schedule:"
crontab -l | grep -F "$CRON_TAG"
