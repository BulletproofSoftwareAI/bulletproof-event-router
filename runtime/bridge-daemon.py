#!/usr/bin/env python3
"""Bridge daemon: tail the event-router routing log -> mirror into downstream consumers.

What this does, in a continuous loop (BRIDGE_POLL_SEC, default 5 s):
  1. Read new routing-log rows from the event-router HTTP API
     (GET /events?after_id=<cursor>) -- never from the database file
  2. session.start events  -> provision a runtime-security session (POST)   [RUNTIME_SECURITY_URL]
  3. session.end events    -> revoke that runtime-security session          [RUNTIME_SECURITY_URL]
  4. agent.dispatch        -> runtime-security behaviour sample             [RUNTIME_SECURITY_URL]
  5. every event           -> lineage node + edge in a data-plane Postgres  [DATA_PLANE_DSN]
  6. n8n execution health  -> router POST /workflows/{name}/health          [N8N_API_KEY + HMAC secret]
  7. cost backfill         -> metrics-engine POST /api/backfill/costs       [ECONOMICS_DSN + HMAC secret]
  8. persist cursor + node map to a state file
Idempotent -- re-runs from the cursor. Every downstream in [brackets] is OFF unless
its setting is present.

SINGLE-WRITER RULE: the router's SQLite database has exactly one opener, the router
process. This daemon must never open it, not even read-only (a read-only SQLite
opener still maps the WAL index and took part in the corruption that crashed the
router with exit 135). It reads through the authenticated API instead.
"""
from __future__ import annotations

import hashlib
import hmac as _hmac
import json
import os
import re
import signal
import socket
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path

try:
    import psycopg2
except ImportError:  # only the opt-in Postgres mirrors need it
    class _Psycopg2Missing:
        """Stand-in so `except psycopg2.Error` clauses work without the package."""

        class Error(Exception):
            pass

        @staticmethod
        def connect(*_args, **_kwargs):
            raise RuntimeError("psycopg2 is not installed; it is required when "
                               "DATA_PLANE_DSN or ECONOMICS_DSN is set (pip install psycopg2-binary)")

    psycopg2 = _Psycopg2Missing()

# --- config ---
CLAUDE_DIR = Path(os.environ.get("CLAUDE_CONFIG_DIR") or (Path.home() / ".claude")).expanduser()
EVENTS_DIR = Path(os.environ.get("EVENTS_DIR") or (CLAUDE_DIR / "events")).expanduser()
RUNTIME_SECURITY_URL = os.environ.get("RUNTIME_SECURITY_URL", "")  # blank = runtime-security mirror off
STATE_PATH = Path(os.environ.get("BRIDGE_STATE") or (CLAUDE_DIR / "observability" / "bridge-state.json"))
LOG_PATH = Path(os.environ.get("BRIDGE_LOG_PATH", "/tmp/observability-bridge.log"))

PG_DSN = os.environ.get("DATA_PLANE_DSN", "")  # blank = lineage mirror off

POLL_SEC = float(os.environ.get("BRIDGE_POLL_SEC", "5"))
DEFAULT_PIPELINE = "default"
HTTP_TIMEOUT = 2.0
# Runtime-security signals (sessions, threats, behavior) only fire for events newer than this.
# Lineage backfills regardless — DAG history is valuable, stale "active sessions" are not.
RS_FRESH_WINDOW_SEC = float(os.environ.get("RS_FRESH_WINDOW_SEC", "600"))  # 10 min

# n8n workflow health syncer — polls n8n executions, updates event-router workflow_health table.
N8N_BASE_URL = os.environ.get("N8N_BASE_URL", "http://localhost:5678")
N8N_API_KEY = os.environ.get("N8N_API_KEY", "")  # injected by launch-bridge.sh; blank = n8n sync off
N8N_SYNC_INTERVAL_SEC = float(os.environ.get("N8N_SYNC_INTERVAL_SEC", "60"))
WORKFLOW_REGISTRY_PATH = Path(os.environ.get("WORKFLOW_REGISTRY_PATH")
                              or (EVENTS_DIR / "workflow-registry.yaml"))

# Optional heartbeat notifications through an operator-supplied script
# (called as: <script> <level> <message> <detail>). Blank = no notifications.
NOTIFY_SCRIPT = Path(os.environ.get("NOTIFY_SCRIPT", ""))
HEARTBEAT_FAIL_THRESHOLD = int(os.environ.get("HEARTBEAT_FAIL_THRESHOLD", "3"))

# Event-router API: routing-log reads and the HMAC-authenticated workflow_health writer.
# The router requires EVENT_ROUTER_TOKEN on every route except /health and /metrics.
EVENT_ROUTER_BASE_URL = os.environ.get("EVENT_ROUTER_BASE_URL", "http://127.0.0.1:8085").rstrip("/")
WORKFLOW_HEALTH_HMAC_SECRET = os.environ.get("WORKFLOW_HEALTH_HMAC_SECRET", "")


def _load_router_token() -> str:
    """EVENT_ROUTER_TOKEN, else the file EVENT_ROUTER_TOKEN_FILE
    (default $CLAUDE_CONFIG_DIR/state/event-router-token)."""
    token = os.environ.get("EVENT_ROUTER_TOKEN", "").strip()
    path = os.environ.get("EVENT_ROUTER_TOKEN_FILE") or str(CLAUDE_DIR / "state" / "event-router-token")
    if not token and path:
        try:
            token = Path(path).expanduser().read_text(encoding="utf-8").strip()
        except OSError:
            token = ""
    return token


EVENT_ROUTER_TOKEN = _load_router_token()


def _router_headers(extra: dict | None = None) -> dict:
    headers = dict(extra or {})
    if EVENT_ROUTER_TOKEN:
        headers["Authorization"] = f"Bearer {EVENT_ROUTER_TOKEN}"
    return headers

# Metrics-engine cost backfill (REQ-OBS-002). The bridge never opens the metrics store
# itself: it sends cost_events candidates to metrics-engine's HMAC-authenticated
# POST /api/backfill/costs, and metrics-engine does the matching and the guarded UPDATE.
METRICS_ENGINE_BASE_URL = os.environ.get("METRICS_ENGINE_BASE_URL", "http://127.0.0.1:8086")
METRICS_BACKFILL_HMAC_SECRET = os.environ.get("METRICS_BACKFILL_HMAC_SECRET", "")
METRICS_BACKFILL_ENABLED = os.environ.get("METRICS_BACKFILL_ENABLED", "1") == "1"
BACKFILL_MAX_CANDIDATES = 2000          # endpoint limit per request (E-1)
BACKFILL_ROLLING_SEC = 32 * 60          # rolling window each cycle
BACKFILL_CHUNK_SEC = 30 * 60            # catch-up step
BACKFILL_OVERLAP_SEC = 120              # chunk/split overlap; metrics-engine trims 60 s per edge
BACKFILL_MIN_WINDOW_SEC = 121           # E-1: end - start must be at least 121 s
BACKFILL_MAX_SPLIT_DEPTH = 4
BACKFILL_MAX_POSTS_PER_CYCLE = 4
BACKFILL_MAX_SCANS_PER_CYCLE = 48
BACKFILL_HTTP_TIMEOUT = 10.0
_backfill_disabled_logged = {"flag": False}

# Shared connection to agent_economics — reused across cycles (see _get_economics_conn).
# Blank = economics live-rate recompute and metrics cost backfill are off.
ECONOMICS_DSN = os.environ.get("ECONOMICS_DSN", "")
# Redis that economics-api reads its live counters from (keys prefixed "econ:").
ECONOMICS_REDIS_HOST = os.environ.get("ECONOMICS_REDIS_HOST", "127.0.0.1")
ECONOMICS_REDIS_PORT = int(os.environ.get("ECONOMICS_REDIS_PORT", "6379"))

# Password of the least-privilege Postgres role the bridge connects as. It comes only
# from the environment (exported by launch-bridge.sh from BRIDGE_ENV_FILE or your secret
# manager). It is passed to psycopg2 as a keyword argument, never embedded in a DSN
# string, and never logged.
PG_PASSWORD = os.environ.get("OBSERVABILITY_BRIDGE_PG_PASSWORD", "")
_DSN_HAS_PASSWORD = re.compile(r"\bpassword\s*=")


def _pg_connect(dsn: str):
    kwargs = {"password": PG_PASSWORD} if PG_PASSWORD else {}
    return psycopg2.connect(dsn, **kwargs)


def _require_pg_credentials() -> None:
    """Fail closed (exit 78, EX_CONFIG) when a Postgres DSN is configured without a password.

    A supervisor that restarts the job shows a missing key as a repeating FATAL line
    instead of a daemon that silently falls back to another identity. With no DSN
    configured at all, the Postgres mirrors are simply off and no password is needed.
    """
    configured = [d for d in (PG_DSN, ECONOMICS_DSN) if d]
    if not configured:
        return
    if PG_PASSWORD or any(_DSN_HAS_PASSWORD.search(d) for d in configured):
        return
    msg = ("FATAL: OBSERVABILITY_BRIDGE_PG_PASSWORD is not set but DATA_PLANE_DSN/ECONOMICS_DSN is; "
           "refusing to start")
    log(msg)
    print(msg, file=sys.stderr, flush=True)
    sys.exit(78)

# --- state ---
def load_state() -> dict:
    if STATE_PATH.exists():
        try:
            return json.loads(STATE_PATH.read_text())
        except (json.JSONDecodeError, OSError):
            pass
    return {"last_rowid": 0, "session_nodes": {}, "session_provisioned": {}}


MAX_SESSION_ENTRIES = 500  # cap session_nodes/session_provisioned so the state file can't grow unbounded


def _prune_session_maps(state: dict) -> None:
    """Keep only the most recent sessions. dicts preserve insertion order,
    so the oldest keys are at the front and get dropped first."""
    for field in ("session_nodes", "session_provisioned"):
        d = state.get(field)
        if isinstance(d, dict) and len(d) > MAX_SESSION_ENTRIES:
            for k in list(d.keys())[:-MAX_SESSION_ENTRIES]:
                del d[k]


def save_state(state: dict) -> None:
    _prune_session_maps(state)
    STATE_PATH.parent.mkdir(parents=True, exist_ok=True)
    tmp = STATE_PATH.with_suffix(".tmp")
    tmp.write_text(json.dumps(state))
    tmp.replace(STATE_PATH)


def log(msg: str) -> None:
    ts = datetime.now(timezone.utc).isoformat()
    line = f"{ts} {msg}\n"
    try:
        with LOG_PATH.open("a") as f:
            f.write(line)
    except OSError:
        pass


# --- runtime-security calls ---
def _http_json(method: str, url: str, body: dict | None = None) -> dict | None:
    data = json.dumps(body).encode() if body is not None else None
    headers = {"Content-Type": "application/json"} if body is not None else {}
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=HTTP_TIMEOUT) as resp:
            return json.loads(resp.read().decode() or "{}")
    except urllib.error.HTTPError as exc:
        log(f"http {method} {url} HTTP {exc.code}: {exc.read()[:200]!r}")
    except (urllib.error.URLError, TimeoutError, OSError, json.JSONDecodeError) as exc:
        log(f"http {method} {url} error: {exc}")
    return None


def _rs_post(path: str, body: dict) -> dict | None:
    """POST to runtime-security, or do nothing when RUNTIME_SECURITY_URL is blank."""
    if not RUNTIME_SECURITY_URL:
        return None
    return _http_json("POST", f"{RUNTIME_SECURITY_URL.rstrip('/')}{path}", body)


def provision_session(session_id: str) -> str | None:
    resp = _rs_post("/api/security/sessions", {
        "agent_id": f"claude-code:{session_id[:12]}",
        "agent_class": "claude-code",
        "scope": {"tools": ["*"], "data_class": "INTERNAL"},
        "ttl_hours": 8,
    })
    return resp.get("session_id") if resp else None


def revoke_session(rs_session_id: str) -> None:
    _rs_post(f"/api/security/sessions/{rs_session_id}/revoke", {"reason": "session_end"})


def emit_threat(text: str, agent_id: str, session_id: str | None) -> None:
    _rs_post("/api/security/threats/check", {
        "text": text,
        "agent_id": agent_id,
        "session_id": session_id,
    })


def emit_behavior(agent_id: str, metric: str, value: float, session_id: str | None) -> None:
    _rs_post("/api/security/behavioral/sample", {
        "agent_id": agent_id,
        "metric": metric,
        "value": value,
        "agent_class": "claude-code",
        "session_id": session_id,
    })


# Reused agent_economics connection — opening a fresh one every 30s cycle exhausted
# Postgres ("too many clients already"). The daemon is single-threaded, so a module-level
# holder is safe. Lazily (re)connected; dropped + reopened on any psycopg2 error.
_eco_conn_holder: dict = {"conn": None}


def _get_economics_conn():
    conn = _eco_conn_holder["conn"]
    if conn is not None and getattr(conn, "closed", 1) == 0:
        return conn
    conn = _pg_connect(ECONOMICS_DSN)
    conn.autocommit = True  # read-only SELECTs — don't hold transactions open
    _eco_conn_holder["conn"] = conn
    return conn


def _drop_economics_conn() -> None:
    conn = _eco_conn_holder.get("conn")
    if conn is not None:
        try:
            conn.close()
        except Exception:  # noqa: BLE001
            pass
    _eco_conn_holder["conn"] = None


_CANDIDATE_SQL = """SELECT id, session_id, created_at,
       CASE WHEN cost_microcents > 0 THEN cost_microcents::float8 / 1000000 ELSE cost_cents::float8 END AS cost_cents,
       input_tokens, output_tokens
  FROM cost_events
 WHERE created_at >= %s AND created_at <= %s AND session_id <> ''
 ORDER BY created_at, id
 LIMIT %s"""

_EARLIEST_SQL = "SELECT min(created_at) FROM cost_events WHERE session_id <> ''"

_INT32_MAX = 2147483647


def _as_utc(dt: datetime) -> datetime:
    """Postgres timestamptz arrives aware; a naive value is taken as UTC."""
    return dt.replace(tzinfo=timezone.utc) if dt.tzinfo is None else dt


def _candidate_from_row(row) -> dict | None:
    """Map one cost_events row to an E-1 candidate, or None if it cannot satisfy the
    endpoint's schema (one bad row would otherwise get the whole batch a 422 and stall
    the catch-up cursor forever)."""
    cid, session_id, created_at, cost_cents, input_tokens, output_tokens = row
    if cid is None or created_at is None or cost_cents is None:
        return None
    if input_tokens is None or output_tokens is None:
        return None
    if not isinstance(session_id, str) or not 1 <= len(session_id) <= 100:
        return None
    cost = float(cost_cents)
    if not (cost == cost and 0.0 <= cost <= 1e9):  # NaN fails the first comparison
        return None
    tin, tout = int(input_tokens), int(output_tokens)
    if not (0 <= tin <= _INT32_MAX and 0 <= tout <= _INT32_MAX) or int(cid) < 1:
        return None
    return {
        "cost_event_id": int(cid),
        "session_id": session_id,
        "created_at": _as_utc(created_at).isoformat(),
        "cost_cents": cost,
        "input_tokens": tin,
        "output_tokens": tout,
    }


def _fetch_cost_candidates(conn, start: datetime, end: datetime, cap: int) -> list[dict]:
    """cost_events rows with a session in [start, end], oldest first, at most ``cap``.

    No synthetic-row filter (D-15, OD-4): the query reads only the 7 columns granted
    to obs_bridge. Callers pass BACKFILL_MAX_CANDIDATES + 1 to detect overflow.
    """
    with conn.cursor() as cur:
        cur.execute(_CANDIDATE_SQL, (start, end, cap))
        rows = cur.fetchall()
    out: list[dict] = []
    dropped = 0
    for row in rows:
        cand = _candidate_from_row(row)
        if cand is None:
            dropped += 1
        else:
            out.append(cand)
    if dropped:
        log(f"metrics backfill: dropped {dropped} cost_events rows outside the endpoint schema "
            f"(window {start.isoformat()}..{end.isoformat()})")
    return out


def _earliest_cost_event(conn) -> datetime | None:
    with conn.cursor() as cur:
        cur.execute(_EARLIEST_SQL)
        row = cur.fetchone()
    if not row or row[0] is None:
        return None
    return _as_utc(row[0])


def _sign_metrics_backfill(body: bytes, ts: str) -> str:
    """HMAC-SHA256(secret, ts + "." + body), lowercase hex (architecture-spec §4)."""
    return _hmac.new(METRICS_BACKFILL_HMAC_SECRET.encode("utf-8"),
                     ts.encode("ascii") + b"." + body, hashlib.sha256).hexdigest()


def _post_metrics_backfill(start: datetime, end: datetime, candidates: list[dict]) -> dict | None:
    """POST one window to metrics-engine (E-1). Returns the JSON reply, or None on failure."""
    body = json.dumps(
        {"window": {"start": start.isoformat(), "end": end.isoformat()}, "candidates": candidates},
        separators=(",", ":"),
    ).encode()
    ts = str(int(time.time()))
    req = urllib.request.Request(
        f"{METRICS_ENGINE_BASE_URL}/api/backfill/costs",
        data=body,
        headers={
            "Content-Type": "application/json",
            "X-Metrics-Backfill-Timestamp": ts,
            "X-Metrics-Backfill-Signature": f"sha256={_sign_metrics_backfill(body, ts)}",
        },
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=BACKFILL_HTTP_TIMEOUT) as resp:
            reply = json.loads(resp.read().decode("utf-8") or "{}")
    except urllib.error.HTTPError as exc:
        try:
            preview = (exc.read()[:120] if hasattr(exc, "read") else b"").decode("utf-8", "replace")
        finally:
            exc.close()
        log(f"metrics backfill POST HTTP {exc.code}: {preview}")
        return None
    except (urllib.error.URLError, TimeoutError, OSError) as exc:
        log(f"metrics backfill POST error: {exc}")
        return None
    except (ValueError, UnicodeDecodeError) as exc:
        log(f"metrics backfill POST error: unreadable reply: {exc}")
        return None
    if not isinstance(reply, dict):
        log("metrics backfill POST error: reply is not a JSON object")
        return None
    return reply


def _backfill_window(conn, start: datetime, end: datetime, depth: int = 0,
                     candidates: list[dict] | None = None) -> int | None:
    """Backfill one window. Returns rows updated, or None if a POST failed.

    More than BACKFILL_MAX_CANDIDATES rows: split into [start, mid+60s] and
    [mid-60s, end] (120 s overlap, so every interior is covered) down to depth 4.
    ``candidates`` lets a caller that already fetched the window skip a second query.
    """
    if candidates is None:
        candidates = _fetch_cost_candidates(conn, start, end, BACKFILL_MAX_CANDIDATES + 1)
    if not candidates:
        return 0
    if len(candidates) > BACKFILL_MAX_CANDIDATES:
        if depth >= BACKFILL_MAX_SPLIT_DEPTH:
            log(f"metrics backfill: window {start.isoformat()}..{end.isoformat()} "
                f"has >{BACKFILL_MAX_CANDIDATES} cost_events, skipped")
            return 0
        mid = start + (end - start) / 2
        half = timedelta(seconds=BACKFILL_OVERLAP_SEC / 2)
        total = 0
        for sub_start, sub_end in ((start, mid + half), (mid - half, end)):
            n = _backfill_window(conn, sub_start, sub_end, depth + 1)
            if n is None:
                return None
            total += n
        return total

    reply = _post_metrics_backfill(start, end, candidates)
    if reply is None:
        return None
    try:
        updated = int(reply.get("updated", 0) or 0)
    except (TypeError, ValueError):
        log(f"metrics backfill POST error: bad 'updated' value {reply.get('updated')!r}")
        return None
    if updated > 0:
        ids = list(reply.get("updated_event_ids") or [])[:5]
        log(f"metrics-engine: backfilled cost/tokens on {updated} task_events rows "
            f"(window {start.isoformat()}..{end.isoformat()}, candidates {len(candidates)}, ids {ids})")
    return updated


def _run_metrics_backfill(state: dict, now: datetime) -> int:
    """One 30 s backfill cycle: the rolling window, then a rate-limited catch-up step.

    Catch-up has no date cutoff (R2, D-13): the cursor starts at the earliest
    cost_event minus 120 s and walks forward 30 min per chunk, at most 4 POSTs and
    48 chunk scans per cycle. Returns the number of task_events rows updated.

    The cursor is a high-water mark (the start of the first window not yet processed),
    never a terminal value: once caught up, a successful rolling window moves it to
    the rolling end minus the overlap, and a failed one leaves it where it is. A bridge
    or metrics-engine outage longer than the rolling window therefore leaves the mark
    behind the next rolling start, and the following cycles catch up from it. A
    legacy "done" value is read as a mark at the rolling start (now - 32 min).
    """
    if not METRICS_BACKFILL_ENABLED or not ECONOMICS_DSN:
        return 0
    if not METRICS_BACKFILL_HMAC_SECRET:
        if not _backfill_disabled_logged["flag"]:
            log("metrics backfill disabled: METRICS_BACKFILL_HMAC_SECRET not set")
            _backfill_disabled_logged["flag"] = True
        return 0

    total = 0
    try:
        conn = _get_economics_conn()

        # 1. Rolling window over the last 32 minutes.
        rolling_end = now - timedelta(seconds=5)
        rolling_start = rolling_end - timedelta(seconds=BACKFILL_ROLLING_SEC)
        n = _backfill_window(conn, rolling_start, rolling_end)
        rolling_ok = n is not None
        total += n or 0

        # 2. Catch-up from the high-water mark.
        key = "metrics_backfill_catchup_cursor"
        raw = state.get(key)
        cursor: datetime | None = None
        if raw == "done":
            cursor = rolling_start
            state[key] = cursor.isoformat()
            save_state(state)
            log(f"metrics backfill catch-up: migrated legacy 'done' to high-water mark {state[key]}")
        elif raw is not None:
            try:
                cursor = _as_utc(datetime.fromisoformat(str(raw)))
            except ValueError:
                log(f"metrics backfill catch-up: unreadable cursor {raw!r}, re-seeding")
        if cursor is None:
            earliest = _earliest_cost_event(conn)
            if earliest is None:
                cursor = rolling_start  # nothing older to catch up on
            else:
                cursor = earliest.replace(microsecond=0) - timedelta(seconds=BACKFILL_OVERLAP_SEC)
            state[key] = cursor.isoformat()
            save_state(state)
            log(f"metrics backfill catch-up seeded at {state[key]}")

        target = rolling_start - timedelta(seconds=60)
        step = timedelta(seconds=BACKFILL_CHUNK_SEC)
        overlap = timedelta(seconds=BACKFILL_OVERLAP_SEC)
        posts = scans = 0
        advanced = False
        while (cursor < target and posts < BACKFILL_MAX_POSTS_PER_CYCLE
               and scans < BACKFILL_MAX_SCANS_PER_CYCLE):
            chunk_end = min(cursor + step + overlap, target + overlap)
            chunk_end = max(chunk_end, cursor + timedelta(seconds=BACKFILL_MIN_WINDOW_SEC))
            candidates = _fetch_cost_candidates(conn, cursor, chunk_end, BACKFILL_MAX_CANDIDATES + 1)
            scans += 1
            if candidates:
                n = _backfill_window(conn, cursor, chunk_end, candidates=candidates)
                if n is None:
                    break  # hold the cursor; retried next cycle (the UPDATE is guarded)
                total += n
                posts += 1
            # End of the processed window, less the overlap: cursor + step, or the
            # target when the chunk was clamped to it.
            cursor = max(cursor, chunk_end - overlap)
            state[key] = cursor.isoformat()
            save_state(state)
            advanced = True

        if advanced:
            log(f"metrics backfill catch-up: cursor={cursor.isoformat()} target={target.isoformat()} "
                f"posts={posts} scans={scans}")
        if cursor >= target:
            if advanced:
                log("metrics backfill catch-up complete")
            # Caught up. A successful rolling window covered everything up to its end
            # (metrics-engine trims 60 s per edge, so the next window starts one overlap
            # earlier); a failed one leaves the mark for the next cycle to catch up from.
            mark = rolling_end - overlap
            if rolling_ok and mark > cursor:
                state[key] = mark.isoformat()
                save_state(state)
        return total
    except psycopg2.Error as exc:
        log(f"metrics backfill economics query failed: {exc}; will reconnect next cycle")
        _drop_economics_conn()
        return 0


def _recompute_economics_rate() -> None:
    """Compute hourly cost rate from cost_events and write to Redis directly.

    economics-api's metering engine populates `budget:*` and SADD `metrics:live:active_agents`
    on every event, but it never sets `metrics:live:cost_rate_cents_per_hour` or resets the
    `events_per_minute` counter. We compute the rate here on each cycle (cheap query) and
    write it straight to the economics Redis (ECONOMICS_REDIS_HOST / ECONOMICS_REDIS_PORT)
    with the econ: prefix.

    Off when ECONOMICS_DSN is blank.
    """
    if not ECONOMICS_DSN:
        return
    try:
        # Query Postgres for the past hour's total cost (reused connection)
        conn = _get_economics_conn()
        try:
            with conn.cursor() as cur:
                cur.execute(
                    """SELECT
                         COALESCE(SUM(cost_cents), 0)::bigint AS hour_cents,
                         COUNT(*) AS hour_events,
                         COUNT(*) FILTER (WHERE created_at >= NOW() - INTERVAL '1 minute') AS last_min_events
                       FROM cost_events
                       WHERE created_at >= NOW() - INTERVAL '1 hour'"""
                )
                hour_cents, hour_events, last_min_events = cur.fetchone()
        except psycopg2.Error:
            _drop_economics_conn()
            raise

        # Write to Redis via the host port — economics-api uses keyPrefix 'econ:'
        sock = socket.create_connection((ECONOMICS_REDIS_HOST, ECONOMICS_REDIS_PORT), timeout=2.0)
        try:
            def cmd(*args: str) -> str:
                parts = [f"*{len(args)}\r\n"]
                for a in args:
                    parts.append(f"${len(a)}\r\n{a}\r\n")
                sock.sendall("".join(parts).encode())
                resp = sock.recv(4096).decode()
                return resp
            cmd("SET", "econ:metrics:live:cost_rate_cents_per_hour", str(int(hour_cents)))
            cmd("SET", "econ:metrics:live:events_per_minute", str(int(last_min_events)))
        finally:
            sock.close()
    except (psycopg2.Error, OSError, ValueError) as exc:
        log(f"economics rate recompute failed: {exc}")


# REMOVED in 1.1.0 — _post_economics_cost(). It posted a FABRICATED cost event on
# every agent.dispatch: hardcoded 3000 input / 500 output tokens and a fixed model
# and tier, ~8 cents each. None of it was measured, and in practice the synthetic
# rows came to outweigh measured spend by orders of magnitude, so almost every
# dollar the economics dashboard reported was invented.
#
# Do NOT reinstate this. routing_log genuinely has no token counts, so the only
# honest options are to report nothing for tool dispatches, or to source real
# counts from something that has them. Estimating and writing it to the same
# column as measured spend makes the whole dashboard unfalsifiable.


# --- data-plane lineage writer ---
def pg_insert_node(cur, operation: str, agent_id: str, session_id: str,
                   tier: str, metadata: dict, transform_fn: str | None = None) -> str:
    meta_with_pipeline = dict(metadata)
    meta_with_pipeline.setdefault("pipeline_id", DEFAULT_PIPELINE)
    if transform_fn:
        cur.execute(
            """INSERT INTO lineage_nodes (node_id, operation, agent_id, session_id, tier, transform_fn, metadata, created_at)
               VALUES (gen_random_uuid(), %s, %s, %s, %s, %s, %s::jsonb, NOW())
               RETURNING node_id::text""",
            (operation, agent_id, session_id, tier, transform_fn, json.dumps(meta_with_pipeline)),
        )
    else:
        cur.execute(
            """INSERT INTO lineage_nodes (node_id, operation, agent_id, session_id, tier, metadata, created_at)
               VALUES (gen_random_uuid(), %s, %s, %s, %s, %s::jsonb, NOW())
               RETURNING node_id::text""",
            (operation, agent_id, session_id, tier, json.dumps(meta_with_pipeline)),
        )
    return cur.fetchone()[0]


def pg_insert_edge(cur, from_node: str, to_node: str, transform: str | None) -> None:
    cur.execute(
        """INSERT INTO lineage_edges (from_node, to_node, transform_applied)
           VALUES (%s::uuid, %s::uuid, %s)
           ON CONFLICT DO NOTHING""",
        (from_node, to_node, transform),
    )


# --- routing log reader ---
# Single-writer rule: the router process is the only opener of its SQLite database.
# The bridge reads the routing log through the authenticated HTTP API, using the
# routing_log id as a cursor (GET /events?after_id=N returns rows with id > N,
# oldest first). There is no fallback to opening the file: when the router is down
# there is nothing new to read, and the next cycle resumes from the same cursor.
ROUTER_PAGE_LIMIT = int(os.environ.get("BRIDGE_PAGE_LIMIT", "500"))
ROUTER_HTTP_TIMEOUT = float(os.environ.get("BRIDGE_ROUTER_TIMEOUT_SEC", "5"))
_ROW_FIELDS = ("id", "event_id", "correlation_id", "category", "type", "timestamp")


class RouterReadError(RuntimeError):
    """The router API did not return a usable page of routing-log rows."""


def fetch_new_rows(last_rowid: int) -> list[dict]:
    """Read routing-log rows with id > last_rowid from the router API, oldest first."""
    query = urllib.parse.urlencode({"after_id": int(last_rowid), "limit": ROUTER_PAGE_LIMIT})
    req = urllib.request.Request(
        f"{EVENT_ROUTER_BASE_URL}/events?{query}",
        headers=_router_headers({"Accept": "application/json"}),
        method="GET",
    )
    try:
        with urllib.request.urlopen(req, timeout=ROUTER_HTTP_TIMEOUT) as resp:
            data = json.loads(resp.read().decode("utf-8") or "{}")
    except urllib.error.HTTPError as exc:
        exc.close()
        raise RouterReadError(f"router GET /events HTTP {exc.code}") from None
    except (urllib.error.URLError, TimeoutError, OSError) as exc:
        raise RouterReadError(f"router GET /events error: {exc}") from None
    except (ValueError, UnicodeDecodeError) as exc:
        raise RouterReadError(f"router GET /events unreadable reply: {exc}") from None
    events = data.get("events") if isinstance(data, dict) else None
    if not isinstance(events, list):
        raise RouterReadError("router GET /events reply has no 'events' list")
    rows: list[dict] = []
    for ev in events:
        if not isinstance(ev, dict) or not isinstance(ev.get("id"), int):
            continue
        if ev["id"] <= last_rowid:
            continue  # defensive: never move the cursor backwards
        rows.append({k: ev.get(k) for k in _ROW_FIELDS})
    rows.sort(key=lambda r: r["id"])
    return rows


def fetch_event_payload(event_id: str) -> dict:
    """Routing_log doesn't store payload; we lost it. Best-effort empty."""
    return {}


# --- main loop ---
def process_batch(rows, state, pg_conn) -> int:
    """Mirror one page of rows. ``pg_conn`` None = lineage mirror off (DATA_PLANE_DSN blank)."""
    if not rows:
        return 0
    if pg_conn is None:
        return _process_rows(rows, state, None)
    with pg_conn:
        with pg_conn.cursor() as cur:
            return _process_rows(rows, state, cur)


def _process_rows(rows, state, cur) -> int:
    written = 0
    session_nodes = state.setdefault("session_nodes", {})
    session_prov = state.setdefault("session_provisioned", {})
    now_utc = datetime.now(timezone.utc)
    for row in rows:
        cat, etype = row["category"], row["type"]
        corr = row["correlation_id"] or "unknown"
        agent_id = f"claude-code:{corr[:12]}"
        key = f"{cat}.{etype}"

        # Is this event fresh enough to trigger runtime-security signals?
        fresh = False
        ts_str = row.get("timestamp")
        if ts_str:
            try:
                ts = datetime.fromisoformat(ts_str.replace("Z", "+00:00"))
                fresh = (now_utc - ts).total_seconds() <= RS_FRESH_WINDOW_SEC
            except ValueError:
                pass

        # Runtime-security: track sessions (fresh only — stale replays would inflate active count)
        if fresh:
            if key == "session.start":
                rs_id = provision_session(corr)
                if rs_id:
                    session_prov[corr] = rs_id
            elif key == "session.end":
                rs_id = session_prov.pop(corr, None)
                if rs_id:
                    revoke_session(rs_id)
            elif key == "agent.dispatch":
                emit_behavior(agent_id, "tool_dispatch_rate", 1.0, corr)
                # No cost event is posted here. See _post_economics_cost's
                # removal note above: routing_log carries no token counts,
                # and inventing them corrupted the cost_events table.

        if cur is not None:
            # Lineage: every event becomes a node, chained to prior node in same session
            op = {
                "session.start": "source",
                "session.end": "output",
                "session.user_prompt": "source",
                "agent.dispatch": "transform",
                "agent.complete": "transform",
                "agent.fail": "transform",
                "session.notification": "transform",
            }.get(key, "transform")

            metadata = {
                "event_category": cat,
                "event_type": etype,
                "event_id": row["event_id"],
                "router_timestamp": row["timestamp"],
                "pipeline_id": DEFAULT_PIPELINE,
                "source_type": key if op == "source" else None,
                "destination_type": key if op == "output" else None,
            }
            metadata = {k: v for k, v in metadata.items() if v is not None}

            node_id = pg_insert_node(
                cur, op, agent_id, corr,
                tier="INTERNAL",
                metadata=metadata,
                transform_fn=key if op == "transform" else None,
            )

            # Edge from previous node in this session (DAG chain)
            prev = session_nodes.get(corr)
            if prev:
                pg_insert_edge(cur, prev, node_id, transform=key)
            session_nodes[corr] = node_id
        written += 1

        state["last_rowid"] = row["id"]

    return written


# --- n8n workflow health syncer ---
def _load_registry_yaml() -> dict:
    """Parse workflow-registry.yaml without requiring PyYAML.
    The file is simple enough that we extract the (workflow_name, id, sla_minutes) triples by line scan.
    """
    if not WORKFLOW_REGISTRY_PATH.exists():
        return {}
    registry: dict[str, dict] = {}
    current_key: str | None = None
    try:
        for raw in WORKFLOW_REGISTRY_PATH.read_text().splitlines():
            line = raw.rstrip()
            if not line or line.lstrip().startswith("#"):
                continue
            # workflow key (2-space indent, ends with ':' and no further chars)
            if line.startswith("  ") and not line.startswith("    ") and line.rstrip().endswith(":"):
                current_key = line.strip().rstrip(":")
                registry[current_key] = {}
            elif current_key and line.startswith("    "):
                stripped = line.strip()
                if ":" in stripped:
                    k, _, v = stripped.partition(":")
                    v = v.strip().strip('"').strip("'")
                    if k.strip() in ("id", "sla_minutes", "enabled", "priority"):
                        registry[current_key][k.strip()] = v
    except OSError:
        return {}
    return registry


def _fetch_n8n_executions(max_pages: int = 4) -> list[dict]:
    """Fetch recent executions across multiple pages (~1000 most recent).
    Returns list of {workflowId, status, startedAt, stoppedAt}.
    """
    if not N8N_API_KEY:
        return []
    out: list[dict] = []
    cursor = ""
    for _ in range(max_pages):
        url = f"{N8N_BASE_URL}/api/v1/executions?limit=250"
        if cursor:
            url += f"&cursor={urllib.parse.quote(cursor)}"
        req = urllib.request.Request(url, headers={"X-N8N-API-KEY": N8N_API_KEY}, method="GET")
        try:
            with urllib.request.urlopen(req, timeout=5.0) as resp:
                data = json.loads(resp.read().decode())
        except (urllib.error.HTTPError, urllib.error.URLError, TimeoutError, OSError, json.JSONDecodeError) as exc:
            log(f"n8n executions fetch failed: {exc}")
            break
        page = data.get("data", []) or []
        out.extend(page)
        cursor = data.get("nextCursor") or ""
        if not cursor or not page:
            break
    return out


def sync_workflow_health() -> int:
    """Poll n8n executions, aggregate per workflow, upsert into event-router workflow_health.

    Returns number of workflows updated.
    """
    registry = _load_registry_yaml()
    if not registry:
        return 0

    executions = _fetch_n8n_executions()
    if not executions:
        return 0

    now = datetime.now(timezone.utc)
    cutoff_24h_ts = now.timestamp() - 86400
    cutoff_7d_ts = now.timestamp() - (7 * 86400)

    # Group executions by workflowId (all, not just last 24h — we want latest run regardless of age)
    by_wf: dict[str, list[dict]] = {}
    for ex in executions:
        wf_id = ex.get("workflowId") or ""
        if not wf_id:
            continue
        by_wf.setdefault(wf_id, []).append(ex)

    def _started_ts(ex: dict) -> float | None:
        started = ex.get("startedAt")
        if not started:
            return None
        try:
            return datetime.fromisoformat(started.replace("Z", "+00:00")).timestamp()
        except ValueError:
            return None

    def _in_24h(ex: dict) -> bool:
        ts = _started_ts(ex)
        return ts is not None and ts >= cutoff_24h_ts

    def _in_7d(ex: dict) -> bool:
        ts = _started_ts(ex)
        return ts is not None and ts >= cutoff_7d_ts

    updated = 0
    try:
        for wf_name, meta in registry.items():
            n8n_id = meta.get("id")
            if not n8n_id:
                continue
            sla_minutes = float(meta.get("sla_minutes") or 60)
            exes = by_wf.get(n8n_id, [])

            # Sort by startedAt desc
            exes_sorted = sorted(exes, key=lambda e: e.get("startedAt") or "", reverse=True)
            last = exes_sorted[0] if exes_sorted else None

            # 24h kept for SLA breach accounting; 7d powers the visible success_count/failure_count
            # so workflows that run weekly stop showing 0/0.
            exes_24h = [e for e in exes if _in_24h(e)]
            exes_7d = [e for e in exes if _in_7d(e)]
            success_window = sum(1 for e in exes_7d if e.get("status") == "success")
            failure_window = sum(1 for e in exes_7d if e.get("status") == "error")

            latency_source = exes_7d or exes
            latencies_ms: list[float] = []
            sla_breaches = 0
            for e in latency_source:
                started = e.get("startedAt")
                stopped = e.get("stoppedAt")
                if not (started and stopped):
                    continue
                try:
                    t0 = datetime.fromisoformat(started.replace("Z", "+00:00"))
                    t1 = datetime.fromisoformat(stopped.replace("Z", "+00:00"))
                    ms = (t1 - t0).total_seconds() * 1000.0
                    if ms >= 0:
                        latencies_ms.append(ms)
                        if e in exes_24h and (ms / 60000.0) > sla_minutes:
                            sla_breaches += 1
                except ValueError:
                    continue

            avg_latency = sum(latencies_ms) / len(latencies_ms) if latencies_ms else 0.0

            if not last:
                # No execution history at all — skip to preserve registry default
                continue
            last_status = "success" if last.get("status") == "success" else (
                "failure" if last.get("status") == "error" else "running"
            )
            last_ts = last.get("startedAt") or last.get("stoppedAt") or ""

            payload = {
                "last_status": last_status,
                "last_run_timestamp": last_ts,
                "success_count_24h": success_window,
                "failure_count_24h": failure_window,
                "avg_latency_ms": avg_latency,
                "sla_breaches_24h": sla_breaches,
            }
            if _post_workflow_health(wf_name, payload):
                updated += 1
    finally:
        pass

    return updated


def _post_workflow_health(wf_name: str, payload: dict) -> bool:
    """POST a workflow health update to the event-router (HMAC-signed, bearer token).

    Returns True on success. Without WORKFLOW_HEALTH_HMAC_SECRET the update is
    skipped; the bridge never writes the router's database directly.
    """
    body = json.dumps(payload, separators=(",", ":")).encode()
    url = f"{EVENT_ROUTER_BASE_URL}/workflows/{urllib.parse.quote(wf_name)}/health"

    if not WORKFLOW_HEALTH_HMAC_SECRET:
        log(f"workflow_health: HMAC secret missing, skipping {wf_name} (set WORKFLOW_HEALTH_HMAC_SECRET)")
        return False

    sig = _hmac.new(WORKFLOW_HEALTH_HMAC_SECRET.encode(), body, hashlib.sha256).hexdigest()
    req = urllib.request.Request(
        url,
        data=body,
        headers=_router_headers({
            "Content-Type": "application/json",
            "X-Workflow-Health-Signature": f"sha256={sig}",
        }),
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=4.0) as resp:
            resp.read()
        return True
    except urllib.error.HTTPError as exc:
        body_preview = (exc.read()[:120] if hasattr(exc, "read") else b"").decode("utf-8", "replace")
        log(f"workflow_health POST {wf_name} HTTP {exc.code}: {body_preview}")
        return False
    except (urllib.error.URLError, TimeoutError, OSError) as exc:
        log(f"workflow_health POST {wf_name} network error: {exc}")
        return False


def _resolve_notify_executable() -> str | None:
    """Resolve the operator's notify script to a verified, executable absolute path.

    NOTIFY_SCRIPT is operator configuration, never a network/user input. shutil.which()
    returns the path only if it resolves to an executable file on disk (None otherwise),
    so anything that is not an existing executable is rejected before it reaches
    subprocess.
    """
    import shutil
    if not str(NOTIFY_SCRIPT) or str(NOTIFY_SCRIPT) == "." or not NOTIFY_SCRIPT.is_file():
        return None
    return shutil.which(str(NOTIFY_SCRIPT.resolve()))


def notify(level: str, message: str, detail: str = "") -> None:
    """Fire-and-forget heartbeat notification via the operator-configured NOTIFY_SCRIPT.

    The program path is resolved and verified by _resolve_notify_executable(); it is
    invoked with shell=False and a fixed argument vector, so the (internally generated)
    level/message/detail strings cannot be interpreted as a command.
    """
    script = _resolve_notify_executable()
    if not script:
        return
    try:
        import subprocess as _sp
        _sp.Popen(  # noqa: S603
            [script, str(level), str(message), str(detail)],
            shell=False,
            stdout=_sp.DEVNULL, stderr=_sp.DEVNULL, close_fds=True,
        )
    except OSError:
        pass


# Startup ping after login/wake: a supervisor can start the bridge before the network
# is up, so a notifier that needs the internet fails its first attempts. When
# NOTIFY_PROBE_HOST is set (host[:port], default port 443), wait for DNS + outbound TCP
# to it on a background thread so startup itself is never delayed. Blank = no wait.
STARTUP_NOTIFY_WAIT_S = float(os.environ.get("NOTIFY_STARTUP_WAIT_SEC", "120"))


def _network_probe() -> tuple[str, int] | None:
    raw = os.environ.get("NOTIFY_PROBE_HOST", "").strip()
    if not raw:
        return None
    host, _, port = raw.partition(":")
    try:
        return host, int(port or 443)
    except ValueError:
        return host, 443


def notify_when_online(level: str, message: str, detail: str = "") -> None:
    probe = _network_probe()
    if probe is None or _resolve_notify_executable() is None:
        notify(level, message, detail)
        return

    def _run() -> None:
        deadline = time.monotonic() + STARTUP_NOTIFY_WAIT_S
        while time.monotonic() < deadline:
            try:
                with socket.create_connection(probe, timeout=3.0):
                    break
            except OSError:
                time.sleep(5.0)
        else:
            log(f"network not ready after {STARTUP_NOTIFY_WAIT_S:.0f}s, sending startup ping anyway")
        notify(level, message, detail)

    threading.Thread(target=_run, name="startup-notify", daemon=True).start()


def _open_lineage_conn():
    """Data-plane Postgres connection, or None when DATA_PLANE_DSN is blank."""
    if not PG_DSN:
        return None
    conn = _pg_connect(PG_DSN)
    conn.autocommit = False
    return conn


def main_loop() -> None:
    _require_pg_credentials()
    state = load_state()
    log(f"bridge starting, last_rowid={state.get('last_rowid', 0)}, router={EVENT_ROUTER_BASE_URL}, "
        f"router_token_present={bool(EVENT_ROUTER_TOKEN)}, lineage={'on' if PG_DSN else 'off'}, "
        f"runtime_security={'on' if RUNTIME_SECURITY_URL else 'off'}, n8n_key_present={bool(N8N_API_KEY)}, "
        f"metrics_backfill_secret_present={bool(METRICS_BACKFILL_HMAC_SECRET)}")
    notify_when_online("info", "observability-bridge started",
                       f"cursor={state.get('last_rowid', 0)} n8n_key={'yes' if N8N_API_KEY else 'no'}")

    # A lineage Postgres that is down at start is not fatal: log it and retry at the top
    # of every cycle. While it is configured but unreachable, no batch is mirrored and
    # the router cursor holds, so no event is passed without its lineage row.
    try:
        pg_conn = _open_lineage_conn()
    except psycopg2.Error as exc:
        log(f"postgres connect failed at startup: {exc}; retrying each cycle, cursor held")
        pg_conn = None

    stop = {"flag": False}
    signal.signal(signal.SIGTERM, lambda *_: stop.__setitem__("flag", True))
    signal.signal(signal.SIGINT, lambda *_: stop.__setitem__("flag", True))

    next_n8n_sync = 0.0
    next_economics_recompute = 0.0
    consecutive_failures = 0
    last_alerted_failure = False
    while not stop["flag"]:
        cycle_failed = False
        try:
            if PG_DSN and pg_conn is None:
                pg_conn = _open_lineage_conn()
            rows = fetch_new_rows(state["last_rowid"])
            if rows:
                n = process_batch(rows, state, pg_conn)
                if n:
                    log(f"processed {n} events, cursor={state['last_rowid']}")
                    save_state(state)

            now_ts = time.time()
            if now_ts >= next_n8n_sync:
                try:
                    updated = sync_workflow_health()
                    if updated:
                        log(f"workflow_health: updated {updated} workflows from n8n")
                except Exception as exc:  # noqa: BLE001
                    log(f"workflow_health sync error: {exc!r}")
                    cycle_failed = True
                next_n8n_sync = now_ts + N8N_SYNC_INTERVAL_SEC

            # Recompute economics live cost rate every 30s (cheap query)
            if now_ts >= next_economics_recompute:
                _recompute_economics_rate()
                # Same cadence: backfill task_events cost/tokens through metrics-engine's HTTP endpoint
                try:
                    _run_metrics_backfill(state, datetime.now(timezone.utc))
                except Exception as exc:  # noqa: BLE001
                    log(f"metrics backfill error: {exc!r}")
                next_economics_recompute = now_ts + 30.0
        except RouterReadError as exc:
            log(f"{exc}; cursor held at {state.get('last_rowid', 0)}")
            cycle_failed = True
        except psycopg2.Error as exc:
            log(f"postgres error: {exc}; reconnecting")
            cycle_failed = True
            try:
                if pg_conn is not None:
                    pg_conn.close()
            except Exception:
                pass
            time.sleep(2)
            try:
                pg_conn = _open_lineage_conn()
            except psycopg2.Error as exc2:
                log(f"postgres reconnect failed: {exc2}")
                pg_conn = None
        except Exception as exc:  # noqa: BLE001
            log(f"unexpected error: {exc!r}")
            cycle_failed = True

        # Heartbeat accounting
        if cycle_failed:
            consecutive_failures += 1
            if consecutive_failures >= HEARTBEAT_FAIL_THRESHOLD and not last_alerted_failure:
                notify(
                    "error", "observability-bridge degraded",
                    f"{consecutive_failures} consecutive cycle failures; see {LOG_PATH}",
                )
                last_alerted_failure = True
        else:
            if last_alerted_failure:
                notify("success", "observability-bridge recovered", "cycles green again")
                last_alerted_failure = False
            consecutive_failures = 0

        time.sleep(POLL_SEC)

    save_state(state)
    if pg_conn is not None:
        pg_conn.close()
    _drop_economics_conn()
    log("bridge stopped")
    notify("warn", "observability-bridge stopped", "process exited cleanly via signal")


if __name__ == "__main__":
    main_loop()
