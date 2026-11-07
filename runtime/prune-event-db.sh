#!/usr/bin/env bash
# prune-event-db.sh — stable entry point for a scheduler (launchd, cron, systemd timer).
#
#   runtime/prune-event-db.sh [--dry-run] [--verbose]
#
# Asks the event-router to prune its own database via POST /admin/prune. It does NOT
# open the database, and neither may anything else on the host: the router is the
# database's only writer (see runtime/prune_event_db.py and app/retention.py).
#
# The router also prunes on its own schedule (PRUNE_INTERVAL_SECONDS, default daily),
# so this job is optional; use it when you want the run at a fixed wall-clock time
# or want its result in your scheduler's logs.
set -uo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
PY="${PRUNE_PYTHON:-}"
if [ -z "$PY" ]; then
  PY=$(command -v python3 2>/dev/null || true)
fi
[ -n "$PY" ] || { echo "prune-event-db: python3 not found" >&2; exit 2; }

exec "$PY" "$HERE/prune_event_db.py" "$@"
