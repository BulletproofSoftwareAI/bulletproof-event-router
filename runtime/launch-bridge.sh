#!/usr/bin/env bash
# Wrapper that collects the bridge's secrets at start, then execs the bridge daemon.
# Keeps secrets out of scheduler config files (launchd plists, systemd units, crontabs).
#
# Secrets (each optional; a blank one just switches its feature off):
#   EVENT_ROUTER_TOKEN                bearer token the router requires (routing-log reads,
#                                     workflow_health POSTs)
#   WORKFLOW_HEALTH_HMAC_SECRET       signs workflow_health POSTs to the router
#   METRICS_BACKFILL_HMAC_SECRET      signs cost backfill POSTs to metrics-engine
#   OBSERVABILITY_BRIDGE_PG_PASSWORD  Postgres password (needed only when DATA_PLANE_DSN or
#                                     ECONOMICS_DSN is set; the bridge exits 78 without it)
# A value already exported in the environment wins; otherwise it is read from the
# KEY=VALUE file BRIDGE_ENV_FILE (if set). Values are exported to the bridge only;
# this script never prints them.
#
# Downstream mirrors are opt-in: this wrapper deliberately does NOT set DATA_PLANE_DSN,
# ECONOMICS_DSN or RUNTIME_SECURITY_URL. Export them yourself to enable those integrations.
set -u

VENV_PY="${BRIDGE_PYTHON:-python3}"
BRIDGE="${BRIDGE:-$(cd "$(dirname "$0")" && pwd)/bridge-daemon.py}"

ENV_FILE="${BRIDGE_ENV_FILE:-}"
read_key() { awk -F= -v k="$1" '$1==k{print substr($0,index($0,"=")+1); exit}' "$ENV_FILE"; }

KEYS="EVENT_ROUTER_TOKEN WORKFLOW_HEALTH_HMAC_SECRET METRICS_BACKFILL_HMAC_SECRET OBSERVABILITY_BRIDGE_PG_PASSWORD"
for name in $KEYS; do
    current="${!name:-}"
    if [ -z "$current" ] && [ -n "$ENV_FILE" ] && [ -r "$ENV_FILE" ]; then
        current="$(read_key "$name")"
    fi
    printf -v "$name" '%s' "$current"
    export "${name?}"
done
export METRICS_BACKFILL_ENABLED="${METRICS_BACKFILL_ENABLED:-1}"

# BRIDGE_DRY_RUN=1: report which keys are present (names only) and exit without
# touching docker or starting the bridge.
if [ "${BRIDGE_DRY_RUN:-0}" = "1" ]; then
    for name in $KEYS; do
        if [ -n "${!name:-}" ]; then
            echo "present: $name"
        else
            echo "missing: $name"
        fi
    done
    exit 0
fi

# Pull the n8n API key from a local n8n container when it is not already exported;
# tolerate failure (the bridge runs without it, just no workflow sync).
# N8N_CONTAINER= (empty) disables the lookup.
N8N_CONTAINER="${N8N_CONTAINER-n8n}"
if [ -z "${N8N_API_KEY:-}" ] && [ -n "$N8N_CONTAINER" ] && command -v docker >/dev/null 2>&1; then
    N8N_API_KEY=$(docker exec "$N8N_CONTAINER" env 2>/dev/null | awk -F= '/^N8N_API_KEY=/{print substr($0,index($0,"=")+1)}')
    export N8N_API_KEY
fi

export N8N_BASE_URL="${N8N_BASE_URL:-http://localhost:5678}"
export EVENT_ROUTER_BASE_URL="${EVENT_ROUTER_BASE_URL:-http://127.0.0.1:8085}"

exec "$VENV_PY" "$BRIDGE"
