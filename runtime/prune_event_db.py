#!/usr/bin/env python3
"""Ask the event-router to enforce its database retention policy (API client only).

This script NEVER opens the router's SQLite database. The router is the database's
only writer: retention runs inside the router process (app/retention.py) and is
triggered here through the authenticated ``POST /admin/prune`` endpoint. An earlier
host-side version of this job ran DELETE + VACUUM against the same WAL-mode file the
router container was writing through a Docker Desktop bind mount, which corrupted
the database and crashed the router (exit 135).

Policy (retention days, size cap) is whatever the router reports: routing-rules.yaml
``dead_letter.retention_days`` / ``dead_letter.max_db_size_mb`` when declared there,
else the router's EVENT_DB_RETENTION_DAYS / EVENT_DB_MAX_SIZE_MB, else 30 d / 100 MB.

Configuration (environment):
  EVENT_ROUTER_BASE_URL     router base URL (default http://127.0.0.1:8085)
  EVENT_ROUTER_ADMIN_TOKEN  admin token, if the router has one configured; else
  EVENT_ROUTER_TOKEN        the router's ingest token
  EVENT_ROUTER_TOKEN_FILE   file holding the token, when neither variable is set
                            (default ${CLAUDE_CONFIG_DIR:-~/.claude}/state/event-router-token)
  EVENT_PRUNE_LOG           summary log (default ${CLAUDE_CONFIG_DIR:-~/.claude}/logs/event-db-prune.log;
                            "-" or /dev/null disables)
  EVENT_PRUNE_TIMEOUT_SEC   HTTP timeout, a VACUUM of a large DB takes a while (default 600)

Exit codes: 0 ok · 1 database still over its size cap after the prune ·
            2 router unreachable, unauthorised, busy, or returned an error.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

CLAUDE_DIR = Path(os.environ.get("CLAUDE_CONFIG_DIR") or (Path.home() / ".claude")).expanduser()
BASE_URL = os.environ.get("EVENT_ROUTER_BASE_URL", "http://127.0.0.1:8085").rstrip("/")
LOG_SETTING = os.environ.get("EVENT_PRUNE_LOG", str(CLAUDE_DIR / "logs" / "event-db-prune.log"))
TIMEOUT_SEC = float(os.environ.get("EVENT_PRUNE_TIMEOUT_SEC", "600"))


def resolve_token() -> str:
    for name in ("EVENT_ROUTER_ADMIN_TOKEN", "EVENT_ROUTER_TOKEN"):
        value = os.environ.get(name, "").strip()
        if value:
            return value
    path = os.environ.get("EVENT_ROUTER_TOKEN_FILE") or str(CLAUDE_DIR / "state" / "event-router-token")
    if path:
        try:
            return Path(path).expanduser().read_text(encoding="utf-8").strip()
        except OSError:
            return ""
    return ""


def log_line(text: str) -> None:
    if not LOG_SETTING or LOG_SETTING in ("-", os.devnull):
        return
    path = Path(LOG_SETTING).expanduser()
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        stamp = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        with path.open("a", encoding="utf-8") as fh:
            fh.write(f"{stamp} [api] {text}\n")
    except OSError as exc:
        print(f"prune-event-db: could not write log {path}: {exc}", file=sys.stderr)


def request_prune(dry_run: bool) -> tuple[int, dict | None, str]:
    """POST /admin/prune. Returns (http_status or 0, parsed JSON or None, error text)."""
    token = resolve_token()
    query = urllib.parse.urlencode({"dry_run": "true" if dry_run else "false"})
    headers = {"Accept": "application/json"}
    if token:
        headers["Authorization"] = f"Bearer {token}"
    req = urllib.request.Request(f"{BASE_URL}/admin/prune?{query}", data=b"", headers=headers,
                                 method="POST")
    try:
        with urllib.request.urlopen(req, timeout=TIMEOUT_SEC) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8") or "{}"), ""
    except urllib.error.HTTPError as exc:
        try:
            detail = exc.read()[:200].decode("utf-8", "replace")
        finally:
            exc.close()
        return exc.code, None, detail
    except (urllib.error.URLError, TimeoutError, OSError) as exc:
        return 0, None, str(exc)
    except (ValueError, UnicodeDecodeError) as exc:
        return 0, None, f"unreadable reply: {exc}"


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--dry-run", action="store_true", help="report what would be pruned, change nothing")
    ap.add_argument("--verbose", action="store_true", help="print the full JSON result")
    args = ap.parse_args(argv)

    status, result, error = request_prune(args.dry_run)
    if status != 200 or not isinstance(result, dict) or "summary" not in result:
        hint = {401: "unauthorised: set EVENT_ROUTER_ADMIN_TOKEN or EVENT_ROUTER_TOKEN",
                409: "another prune is already running",
                503: "the router has no EVENT_ROUTER_TOKEN configured"}.get(status, "")
        msg = f"FAILED: router {BASE_URL} status={status or 'unreachable'} {hint} {error}".strip()
        print(f"prune-event-db: {msg}", file=sys.stderr)
        log_line(msg)
        return 2

    print(f"prune-event-db: {result['summary']}")
    if args.verbose:
        print(json.dumps(result, indent=2, sort_keys=True))
    log_line(result["summary"])
    if result.get("over_cap"):
        cap = (result.get("policy") or {}).get("max_db_size_mb")
        print(f"prune-event-db: WARNING database still over the {cap} MB cap", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
