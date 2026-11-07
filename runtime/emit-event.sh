#!/usr/bin/env bash
# Fire-and-forget POST to event-router (:8085). Never blocks the hook.
# Usage: emit-event.sh <category> <type> <payload-json> [correlation_id]
#
# Without <category> and <type> it exits 0 and sends nothing.

set -u
ROUTER="${EVENT_ROUTER_URL:-http://127.0.0.1:8085/events}"
CATEGORY="${1:-}"
TYPE="${2:-}"
# Note: ${3:-{}} mis-parses in bash (yields an extra brace); default explicitly.
PAYLOAD="${3:-}"
[ -z "$PAYLOAD" ] && PAYLOAD='{}'
CORR="${4:-${CLAUDE_CORRELATION_ID:-}}"
SOURCE="${EVENT_SOURCE:-claude-code}"
TS=$(date -u +"%Y-%m-%dT%H:%M:%SZ")

[ -z "$CATEGORY" ] || [ -z "$TYPE" ] && exit 0

if command -v jq >/dev/null 2>&1; then
  BODY=$(jq -cn \
    --arg category "$CATEGORY" \
    --arg type "$TYPE" \
    --argjson payload "$PAYLOAD" \
    --arg source "$SOURCE" \
    --arg timestamp "$TS" \
    --arg corr "$CORR" \
    '{category:$category, type:$type, payload:$payload, source:$source, timestamp:$timestamp}
     + (if $corr == "" then {} else {correlation_id:$corr} end)')
else
  # jq not installed — assemble minimal JSON. PAYLOAD must already be valid JSON.
  CORR_FIELD=""
  [ -n "$CORR" ] && CORR_FIELD=",\"correlation_id\":\"$CORR\""
  BODY="{\"category\":\"$CATEGORY\",\"type\":\"$TYPE\",\"payload\":$PAYLOAD,\"source\":\"$SOURCE\",\"timestamp\":\"$TS\"$CORR_FIELD}"
fi

# The router refuses unauthenticated ingest. Token from EVENT_ROUTER_TOKEN, else the
# file named by EVENT_ROUTER_TOKEN_FILE (default
# ${CLAUDE_CONFIG_DIR:-~/.claude}/state/event-router-token). It is handed to curl as a
# config read from stdin (printf is a shell builtin), so it never appears in the
# process list.
TOKEN="${EVENT_ROUTER_TOKEN:-}"
TOKEN_FILE="${EVENT_ROUTER_TOKEN_FILE:-${CLAUDE_CONFIG_DIR:-$HOME/.claude}/state/event-router-token}"
if [ -z "$TOKEN" ] && [ -r "$TOKEN_FILE" ]; then
  TOKEN=$(tr -d '\r\n' < "$TOKEN_FILE")
fi

{
  [ -n "$TOKEN" ] && printf 'header = "Authorization: Bearer %s"\n' "$TOKEN"
  printf 'header = "Content-Type: application/json"\n'
} | curl -s -o /dev/null -m 2 -X POST "$ROUTER" -K - \
  -d "$BODY" 2>/dev/null &
disown 2>/dev/null
exit 0
