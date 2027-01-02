"""
Event Router — PRD 13 implementation.

FastAPI service that:
  - Receives events via POST /events (fire-and-forget by default)
  - Validates against ~/.claude/events/taxonomy.yaml (REQ-ED-001, REQ-ED-006)
  - Matches against routing-rules.yaml with glob patterns (REQ-ED-002, REQ-ED-010)
  - Dispatches to 3 consumer types: n8n webhook, conductor state, direct action (REQ-ED-009)
  - Failed deliveries → SQLite DLQ with replay (REQ-ED-004, REQ-ED-011)
  - Logs every routing decision (REQ-ED-012)
  - Workflow health tracking against SLA (REQ-ED-008)
  - Hot-reload of routing rules without restart (REQ-ED-010)
  - Correlation ID propagation (REQ-ED-014)
  - Retention of its own database (POST /admin/prune + internal scheduler)

Single-writer rule: this process is the ONLY thing that opens the database at
DLQ_PATH. Host scripts, pollers and other containers must use the HTTP API
(GET /events?after_id=..., POST /admin/prune) and never open the file, not even
read-only. See app/retention.py for why.
"""

from __future__ import annotations

import asyncio
import fnmatch
import hashlib
import hmac as _hmac
import json
import logging
import math
import os
import sqlite3
import time
import uuid
from contextlib import asynccontextmanager, closing
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import httpx
import yaml
from fastapi import FastAPI, HTTPException, Query, Request, WebSocket, WebSocketDisconnect
from fastapi.encoders import jsonable_encoder
from fastapi.exceptions import RequestValidationError
from fastapi.responses import HTMLResponse, JSONResponse, PlainTextResponse, Response
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates
from pydantic import BaseModel, Field, field_validator

from . import __version__
from . import health_v1
from . import retention
from .signin import BrowserSignin, signin_enabled

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
log = logging.getLogger("event-router")


def _lg(value: object, limit: int = 200) -> str:
    """Render an untrusted value safe for a single log line.

    Event categories, types and correlation ids arrive from callers. Written to
    the log verbatim, a value containing CR/LF can forge additional log entries,
    and control characters can corrupt a terminal reading the log
    (CodeQL py/log-injection).
    """
    text = str(value)
    text = text.replace("\r", "\\r").replace("\n", "\\n")
    text = "".join(ch if ch.isprintable() else "\\x%02x" % ord(ch) for ch in text)
    return text[:limit] + ("…" if len(text) > limit else "")

# --- Config paths (env-overridable) ---
EVENTS_DIR = Path(os.environ.get("EVENTS_DIR", str(Path.home() / ".claude" / "events")))
TAXONOMY_PATH = EVENTS_DIR / "taxonomy.yaml"
ROUTES_PATH = EVENTS_DIR / "routing-rules.yaml"
REGISTRY_PATH = EVENTS_DIR / "workflow-registry.yaml"
DLQ_PATH = Path(os.environ.get("DLQ_PATH", str(EVENTS_DIR / "dead-letter-queue.sqlite")))

DLQ_RETENTION_DAYS = int(os.environ.get("DLQ_RETENTION_DAYS", "30"))
DLQ_MAX_RETRIES = int(os.environ.get("DLQ_MAX_RETRIES", "3"))
DLQ_RETRY_INTERVAL_SECONDS = int(os.environ.get("DLQ_RETRY_INTERVAL_SECONDS", "60"))
N8N_BASE_URL = os.environ.get("N8N_BASE_URL", "http://localhost:5678")
WEBHOOK_TIMEOUT_SECONDS = float(os.environ.get("WEBHOOK_TIMEOUT_SECONDS", "10"))
ROUTING_RELOAD_SECONDS = int(os.environ.get("ROUTING_RELOAD_SECONDS", "30"))

# SQLite connection settings. busy_timeout makes a writer wait for a concurrent
# in-process writer (e.g. a prune batch) instead of failing with "database is locked".
SQLITE_BUSY_TIMEOUT_MS = int(os.environ.get("SQLITE_BUSY_TIMEOUT_MS", "30000"))
_JOURNAL_MODES = {"WAL", "DELETE", "TRUNCATE", "PERSIST"}
SQLITE_JOURNAL_MODE = os.environ.get("SQLITE_JOURNAL_MODE", "WAL").strip().upper()
if SQLITE_JOURNAL_MODE not in _JOURNAL_MODES:
    raise RuntimeError(f"SQLITE_JOURNAL_MODE must be one of {sorted(_JOURNAL_MODES)}")

# Retention (app/retention.py). Thresholds come from routing-rules.yaml when it declares
# them; the env values below are fallbacks. PRUNE_INTERVAL_SECONDS=0 disables the
# internal scheduler (POST /admin/prune still works).
EVENT_DB_RETENTION_DAYS = os.environ.get("EVENT_DB_RETENTION_DAYS")
EVENT_DB_MAX_SIZE_MB = os.environ.get("EVENT_DB_MAX_SIZE_MB")
PRUNE_INTERVAL_SECONDS = int(os.environ.get("PRUNE_INTERVAL_SECONDS", "86400"))
PRUNE_INITIAL_DELAY_SECONDS = int(os.environ.get("PRUNE_INITIAL_DELAY_SECONDS", "600"))
PRUNE_BATCH_ROWS = int(os.environ.get("PRUNE_BATCH_ROWS", str(retention.DEFAULT_BATCH_ROWS)))
EVENT_ARCHIVE_DIR = os.environ.get("EVENT_ARCHIVE_DIR", str(DLQ_PATH.parent / "archives"))
EVENT_ARCHIVE_RETENTION_DAYS = int(os.environ.get("EVENT_ARCHIVE_RETENTION_DAYS",
                                                  str(retention.DEFAULT_ARCHIVE_RETENTION_DAYS)))

# --- In-memory state ---
_state: dict[str, Any] = {
    "taxonomy": {},
    "routes": {"global": {}, "routes": []},
    "registry": {"workflows": {}},
    "config_mtime": {"taxonomy": 0, "routes": 0, "registry": 0},
    "metrics": {
        "events_received_total": 0,
        "events_routed_total": 0,
        "events_dlq_total": 0,
        "events_per_category": {},
        "started_at": time.time(),
        "last_reload": 0,
        "p99_routing_latency_ms": 0.0,
        "_recent_latencies": [],
    },
    "ws_clients": set(),
    "last_prune": None,
}


# --- Models ---

# SQLite stores INTEGER as a signed 64-bit value; binding a larger Python int raises.
SQLITE_INT_MIN = -(2**63)
SQLITE_INT_MAX = 2**63 - 1


def _has_lone_surrogate(text: str) -> bool:
    """True when ``text`` holds a lone UTF-16 surrogate (U+D800-U+DFFF).

    JSON lets a request spell one as an escape such as "\\ud800", and Python decodes it
    into a str that has no UTF-8 encoding: SQLite, a webhook body and a JSON response all
    raise on it.
    """
    try:
        text.encode("utf-8")
    except UnicodeEncodeError:
        return True
    return False


def _path_text(node: tuple[Any, Any] | None) -> str:
    """Render a path node chain ``(parent, key or index)`` as ``["a"][1]["b"]``.
    Keys are JSON-escaped (ASCII), so the text is always safe to echo."""
    steps: list[str] = []
    while node is not None:
        node, step = node
        steps.append(f"[{step}]" if isinstance(step, int) else f"[{json.dumps(step)[:80]}]")
    return "".join(reversed(steps))


def _scalar_problem(item: Any) -> str | None:
    if isinstance(item, str) and _has_lone_surrogate(item):
        return "contains a lone UTF-16 surrogate (U+D800-U+DFFF), which is not valid Unicode text"
    if isinstance(item, float) and not math.isfinite(item):
        return "contains a number that is not finite (NaN or Infinity)"
    return None


def _unencodable(value: Any) -> str | None:
    """Why ``value`` cannot be stored or re-sent as UTF-8 JSON, or None when it can.

    Refused: a string or object key holding a lone UTF-16 surrogate, and a number that is
    not finite (NaN, Infinity, or a literal such as 1e400 that overflows to infinity).
    The walk is iterative, so a deeply nested payload cannot exhaust the stack. It keeps
    one iterator per open container, so its memory grows with the nesting depth only,
    and it renders the path (from parent links) once, when a problem is found. It
    reports the first problem in document order. The returned text names where the
    problem is and never repeats the offending value.
    """
    def found(problem: str, node: tuple[Any, Any] | None) -> str:
        path = _path_text(node)
        return f"{problem} at {path}" if path else problem

    def entries(container: dict[Any, Any] | list[Any]) -> Any:
        return iter(container.items()) if isinstance(container, dict) else enumerate(container)

    if not isinstance(value, (dict, list)):
        problem = _scalar_problem(value)
        return found(problem, None) if problem else None
    stack: list[tuple[Any, tuple[Any, Any] | None]] = [(entries(value), None)]
    while stack:
        items, node = stack[-1]
        for key, child in items:
            if isinstance(key, str) and _has_lone_surrogate(key):
                return found("contains an object key with a lone UTF-16 surrogate (U+D800-U+DFFF)", node)
            if isinstance(child, (dict, list)):
                stack.append((entries(child), (node, key)))
                break  # descend; this container's iterator resumes when the child is done
            problem = _scalar_problem(child)
            if problem:
                return found(problem, (node, key))
        else:
            stack.pop()
    return None


def _json_safe(value: Any) -> Any:
    """``value`` with every string holding a lone surrogate backslash-escaped and every
    non-finite float turned into its name, so a response that echoes request input can
    always be rendered. Anything else is returned unchanged."""
    if isinstance(value, str):
        return value.encode("utf-8", "backslashreplace").decode("utf-8") if _has_lone_surrogate(value) else value
    if isinstance(value, float) and not math.isfinite(value):
        return str(value)
    if isinstance(value, dict):
        return {_json_safe(k): _json_safe(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_json_safe(v) for v in value]
    return value


class IncomingEvent(BaseModel):
    """REQ-ED-006: every event must include category, type, payload, source, timestamp, correlation_id."""

    category: str
    type: str
    payload: dict[str, Any] = Field(default_factory=dict)
    source: str
    timestamp: str | None = None
    correlation_id: str | None = None

    @field_validator("category")
    @classmethod
    def _valid_category(cls, v: str) -> str:
        if not v or "." in v:
            raise ValueError("category must be a non-empty taxonomy key without dots")
        return v

    @field_validator("category", "type", "source", "timestamp", "correlation_id", "payload")
    @classmethod
    def _encodable(cls, v: Any) -> Any:
        # Refused here, at the edge, with a 422: past this point the value crashes the
        # routing-log insert or the webhook body and the caller gets a 500.
        problem = _unencodable(v)
        if problem:
            raise ValueError(problem)
        return v


# --- DLQ (SQLite) ---

DLQ_SCHEMA = """
CREATE TABLE IF NOT EXISTS dlq (
    event_id TEXT PRIMARY KEY,
    event_category TEXT NOT NULL,
    event_type TEXT NOT NULL,
    event_payload TEXT NOT NULL,
    target_consumer TEXT NOT NULL,
    failure_reason TEXT NOT NULL,
    retry_count INTEGER NOT NULL DEFAULT 0,
    first_failure_timestamp TEXT NOT NULL,
    last_retry_timestamp TEXT,
    status TEXT NOT NULL DEFAULT 'pending',
    expiry_timestamp TEXT NOT NULL,
    correlation_id TEXT
);
CREATE INDEX IF NOT EXISTS idx_dlq_category ON dlq(event_category);
CREATE INDEX IF NOT EXISTS idx_dlq_status ON dlq(status);
CREATE INDEX IF NOT EXISTS idx_dlq_first_failure ON dlq(first_failure_timestamp);

CREATE TABLE IF NOT EXISTS routing_log (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    event_id TEXT NOT NULL,
    correlation_id TEXT,
    category TEXT NOT NULL,
    type TEXT NOT NULL,
    matched_rules TEXT NOT NULL,
    consumers_targeted TEXT NOT NULL,
    delivery_status TEXT NOT NULL,
    routing_latency_ms REAL NOT NULL,
    timestamp TEXT NOT NULL,
    payload_json TEXT
);
CREATE INDEX IF NOT EXISTS idx_log_event_id ON routing_log(event_id);
CREATE INDEX IF NOT EXISTS idx_log_correlation ON routing_log(correlation_id);
CREATE INDEX IF NOT EXISTS idx_log_timestamp ON routing_log(timestamp);

CREATE TABLE IF NOT EXISTS workflow_health (
    workflow_name TEXT PRIMARY KEY,
    last_status TEXT,
    last_run_timestamp TEXT,
    success_count_24h INTEGER NOT NULL DEFAULT 0,
    failure_count_24h INTEGER NOT NULL DEFAULT 0,
    avg_latency_ms REAL NOT NULL DEFAULT 0,
    sla_breaches_24h INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS delayed_dispatch (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    bucket TEXT NOT NULL UNIQUE,
    due_at TEXT NOT NULL,
    consumer_json TEXT NOT NULL,
    event_json TEXT NOT NULL,
    event_count INTEGER NOT NULL DEFAULT 1,
    status TEXT NOT NULL DEFAULT 'pending',
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_delayed_due ON delayed_dispatch(status, due_at);
"""


def _decode_text(raw: bytes) -> str:
    return raw.decode("utf-8", "replace")


def db_connect() -> sqlite3.Connection:
    DLQ_PATH.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(DLQ_PATH), timeout=SQLITE_BUSY_TIMEOUT_MS / 1000)
    conn.row_factory = sqlite3.Row
    # Read text leniently. This process only ever writes valid UTF-8, but a row holding
    # invalid bytes (left by another writer or by damage) would otherwise raise on every
    # read and stall every GET /events?after_id= consumer at that row for good. Valid
    # UTF-8 decodes exactly as before; invalid bytes become U+FFFD.
    conn.text_factory = _decode_text
    conn.execute(f"PRAGMA busy_timeout = {SQLITE_BUSY_TIMEOUT_MS}")
    conn.execute(f"PRAGMA journal_mode={SQLITE_JOURNAL_MODE}")
    conn.execute("PRAGMA foreign_keys=ON")
    return conn


def db_init() -> None:
    with closing(db_connect()) as conn:
        conn.executescript(DLQ_SCHEMA)
        # Migration guard: routing_log predates payload_json on existing DBs.
        cols = {row["name"] for row in conn.execute("PRAGMA table_info(routing_log)")}
        if "payload_json" not in cols:
            conn.execute("ALTER TABLE routing_log ADD COLUMN payload_json TEXT")
        conn.commit()


# --- Config loading & hot-reload (REQ-ED-010) ---

def _load_yaml(path: Path) -> dict:
    if not path.exists():
        log.warning("Config %s missing — using empty defaults", path)
        return {}
    try:
        with open(path, "r", encoding="utf-8") as fh:
            return yaml.safe_load(fh) or {}
    except yaml.YAMLError as exc:
        log.error("Failed to parse %s: %s", path, exc)
        return {}
    except UnicodeDecodeError as exc:
        raise OSError(f"{path} is not UTF-8 text: {exc}") from exc


def _categories(taxonomy: Any) -> dict:
    """The event categories of a loaded taxonomy; {} when it has none."""
    found = taxonomy.get("categories") if isinstance(taxonomy, dict) else None
    return found if isinstance(found, dict) else {}


def require_taxonomy() -> None:
    """Stop the start when there is no event list: without it no event could be checked."""
    if not _categories(_state["taxonomy"]):
        why = "has no usable 'categories'" if TAXONOMY_PATH.exists() else "does not exist"
        raise RuntimeError(f"the event router does not start without its event list: {TAXONOMY_PATH} {why}. "
                           "Copy config.example/taxonomy.yaml there, or set EVENTS_DIR to the directory that holds it.")


def reload_configs(force: bool = False) -> dict[str, bool]:
    """Reload taxonomy, routes, and registry if their mtime changed. Returns map of changed configs."""
    changed: dict[str, bool] = {}
    for key, path in (("taxonomy", TAXONOMY_PATH), ("routes", ROUTES_PATH), ("registry", REGISTRY_PATH)):
        if not path.exists():
            continue
        mtime = path.stat().st_mtime
        if force or mtime != _state["config_mtime"][key]:
            data = _load_yaml(path)
            if key == "taxonomy" and data and not _categories(data):
                log.error("%s lists no event categories; keeping the list already loaded", path)
                data = {}
            _state[key] = data if data else _state[key]
            _state["config_mtime"][key] = mtime
            changed[key] = True
    if changed:
        _state["metrics"]["last_reload"] = time.time()
        log.info("Reloaded configs: %s", list(changed.keys()))
    return changed


async def _config_watcher() -> None:
    """Background task: poll config files for mtime changes and reload."""
    while True:
        try:
            await asyncio.sleep(ROUTING_RELOAD_SECONDS)
            reload_configs()
        except asyncio.CancelledError:
            return
        except Exception as exc:
            log.error("Config watcher error: %s", exc)


# --- Validation against taxonomy (REQ-ED-001) ---

def validate_event(category: str, event_type: str) -> tuple[bool, str]:
    """Return (valid, reason). Unknown category/type rejected."""
    cat_def = _categories(_state["taxonomy"]).get(category)
    if cat_def is None:
        return False, f"unknown category: {category}"
    events = cat_def.get("events", {})
    full_type = f"{category}.{event_type}"
    if full_type not in events and event_type not in events:
        # Allow new event types within known category (extensible per PRD spec note "room for growth")
        log.info("Event type %s not in taxonomy but category %s is known — accepting", _lg(event_type), _lg(category))
    return True, "ok"


# --- Routing rule matching (REQ-ED-002) ---

def match_rules(category: str, event_type: str, payload: dict[str, Any]) -> list[dict[str, Any]]:
    """Find rules whose match criteria fit this event. Glob support on category/type."""
    rules = _state.get("routes", {}).get("routes", []) or _state.get("routes", {}).get("rules", [])
    matched: list[dict[str, Any]] = []
    full = f"{category}.{event_type}"
    for rule in rules:
        # Two YAML shapes supported: {event: "category.type", handlers: [...]}  AND  {match: {...}, consumers: [...]}
        if "event" in rule:
            pattern = rule.get("event", "")
            if pattern == full or fnmatch.fnmatch(full, pattern):
                matched.append(rule)
        elif "match" in rule:
            m = rule.get("match", {})
            cat_match = m.get("category", "*")
            type_match = m.get("type", "*")
            if not (fnmatch.fnmatch(category, cat_match) and fnmatch.fnmatch(event_type, type_match)):
                continue
            payload_match = m.get("payload", {})
            if payload_match and not all(payload.get(k) == v for k, v in payload_match.items()):
                continue
            matched.append(rule)
    return matched


# --- Consumer dispatch (REQ-ED-009) ---

async def _dispatch_webhook(consumer: dict[str, Any], event: dict[str, Any]) -> tuple[bool, str]:
    url = consumer.get("url") or consumer.get("endpoint")
    url_env = consumer.get("url_env")
    if url_env:
        url = os.environ.get(url_env, url)
    if not url:
        # Fallback: build from registry
        target = consumer.get("target")
        if target and target in _state.get("registry", {}).get("workflows", {}):
            url = f"{N8N_BASE_URL}/webhook/{target}"
        else:
            return False, "no webhook URL"
    try:
        json.dumps(event, ensure_ascii=False, allow_nan=False).encode("utf-8")
    except (UnicodeEncodeError, ValueError) as exc:
        # The body cannot be encoded as JSON: a lone surrogate or a non-finite number in an
        # event stored before the router refused them (e.g. a DLQ entry). A recorded
        # failure lets the DLQ count it toward its retry budget instead of raising out of
        # the retry loop on every pass.
        return False, f"event cannot be encoded as JSON ({type(exc).__name__})"
    try:
        async with httpx.AsyncClient(timeout=WEBHOOK_TIMEOUT_SECONDS) as client:
            resp = await client.post(url, json=event)
            if 200 <= resp.status_code < 300:
                return True, f"HTTP {resp.status_code}"
            return False, f"HTTP {resp.status_code}: {resp.text[:200]}"
    except httpx.RequestError as exc:
        return False, f"network: {exc}"


async def _dispatch_state_update(consumer: dict[str, Any], event: dict[str, Any]) -> tuple[bool, str]:
    """Conductor state update — append to event_routing.last_event in any active conductor-state.json files."""
    field = consumer.get("field", "event_routing.last_event")
    action = consumer.get("action")
    if action not in (None, "set"):
        # The only state operation is "assign the event to field". Refuse anything else
        # (e.g. increment_counter) instead of overwriting a counter with the event dict.
        log.warning("Conductor action %s is not implemented (only set); field %s left unchanged",
                    _lg(action), _lg(field))
        return False, f"conductor action {action} not implemented"
    target_dir = consumer.get("target_directory") or os.environ.get("CONDUCTOR_STATE_DIR")
    if not target_dir:
        return True, "no target_directory configured (no-op)"
    state_path = Path(target_dir) / "conductor-state.json"
    if not state_path.exists():
        return False, f"conductor-state.json not found at {state_path}"
    try:
        data = json.loads(state_path.read_text())
        # Set nested field
        keys = field.split(".")
        cur = data
        for k in keys[:-1]:
            cur = cur.setdefault(k, {})
        cur[keys[-1]] = event
        state_path.write_text(json.dumps(data, indent=2))
        return True, "state updated"
    except (OSError, json.JSONDecodeError) as exc:
        return False, f"state write failed: {exc}"


async def _dispatch_direct(consumer: dict[str, Any], event: dict[str, Any]) -> tuple[bool, str]:
    """Direct action — log, increment metrics, broadcast to ws clients."""
    action = consumer.get("action", "log_event")
    if action == "log_event":
        log.info("Direct: %s %s %s", _lg(event.get("category")), _lg(event.get("type")), _lg(event.get("correlation_id")))
        return True, "logged"
    if action == "broadcast_ws":
        await _broadcast_ws(event)
        return True, "broadcast"
    # Unknown actions are a visible failure: the consumer is recorded `fail:` and the
    # event goes to the DLQ, never reported as routed while it reached nobody.
    log.warning("Direct action %s is not implemented (only log_event, broadcast_ws); event %s.%s not delivered",
                _lg(action), _lg(event.get("category")), _lg(event.get("type")))
    return False, f"direct action {action} not implemented"


# --- Delayed dispatch with dedup (REQ-ED-002: delay_seconds / dedup_key rule fields) ---

DELAYED_DISPATCH_POLL_SECONDS = int(os.environ.get("DELAYED_DISPATCH_POLL_SECONDS", "30"))


def schedule_delayed_dispatch(consumer: dict[str, Any], event: dict[str, Any], rule_name: str) -> str:
    """Debounce-schedule a consumer dispatch instead of delivering immediately.

    First event for a (rule, consumer, dedup value) bucket opens a fixed window of
    delay_seconds; later events in the window collapse into the pending row (latest
    payload wins, event_count increments) without extending the deadline. After the
    worker delivers, the next event opens a fresh window.
    """
    delay = int(consumer.get("delay_seconds", 0))
    dedup_key = consumer.get("dedup_key")
    dedup_value = str(event.get("payload", {}).get(dedup_key)) if dedup_key else None
    if not dedup_value or dedup_value == "None":
        dedup_value = event["event_id"]  # no dedup field present — window per event
    target = consumer.get("target") or consumer.get("url") or consumer.get("action", "?")
    bucket = f"{rule_name}|{target}|{dedup_value}"
    now = datetime.now(timezone.utc)
    due = datetime.fromtimestamp(now.timestamp() + delay, tz=timezone.utc).isoformat()
    with closing(db_connect()) as conn:
        conn.execute(
            """INSERT INTO delayed_dispatch (bucket, due_at, consumer_json, event_json, created_at, updated_at)
               VALUES (?, ?, ?, ?, ?, ?)
               ON CONFLICT(bucket) DO UPDATE SET
                 event_json = excluded.event_json,
                 event_count = event_count + 1,
                 updated_at = excluded.updated_at
               WHERE status = 'pending'
            """,
            (bucket, due, json.dumps(consumer), json.dumps(event), now.isoformat(), now.isoformat()),
        )
        # A delivered/failed row still occupies the bucket — recycle it into a new window.
        cur = conn.execute(
            "UPDATE delayed_dispatch SET due_at = ?, event_json = ?, event_count = 1, status = 'pending', "
            "created_at = ?, updated_at = ? WHERE bucket = ? AND status != 'pending'",
            (due, json.dumps(event), now.isoformat(), now.isoformat(), bucket),
        )
        conn.commit()
        recycled = cur.rowcount > 0
    log.info("Delayed dispatch %s: bucket=%s due=%s", "rescheduled" if recycled else "scheduled", _lg(bucket), _lg(due))
    return bucket


async def deliver_due_delayed() -> int:
    """One delivery pass: dispatch pending rows whose window has elapsed. Returns count delivered."""
    now_iso = datetime.now(timezone.utc).isoformat()
    with closing(db_connect()) as conn:
        rows = conn.execute(
            "SELECT id, bucket, consumer_json, event_json, event_count FROM delayed_dispatch "
            "WHERE status = 'pending' AND due_at <= ? LIMIT 50",
            (now_iso,),
        ).fetchall()
    delivered = 0
    for row in rows:
        consumer = json.loads(row["consumer_json"])
        event = json.loads(row["event_json"])
        ok, reason = await dispatch_to_consumer(consumer, event)
        with closing(db_connect()) as conn:
            conn.execute(
                "UPDATE delayed_dispatch SET status = ?, updated_at = ? WHERE id = ?",
                ("delivered" if ok else "failed", datetime.now(timezone.utc).isoformat(), row["id"]),
            )
            conn.commit()
        if ok:
            delivered += 1
            log.info("Delayed dispatch delivered: bucket=%s (absorbed %d events): %s",
                     row["bucket"], row["event_count"], reason)
        else:
            log.warning("Delayed dispatch failed: bucket=%s: %s — routing to DLQ", row["bucket"], reason)
            dlq_add(f"{event['event_id']}#delayed:{row['bucket']}", event, json.dumps(consumer), reason)
    return delivered


async def _delayed_dispatch_worker() -> None:
    """Background: deliver delayed dispatches whose window has elapsed."""
    while True:
        try:
            await asyncio.sleep(DELAYED_DISPATCH_POLL_SECONDS)
            await deliver_due_delayed()
        except asyncio.CancelledError:
            return
        except Exception as exc:
            log.error("Delayed dispatch worker error: %s", exc)


async def dispatch_to_consumer(consumer: dict[str, Any], event: dict[str, Any]) -> tuple[bool, str]:
    """Top-level dispatcher routing by consumer.type."""
    ctype = consumer.get("type", "webhook")
    if ctype in ("webhook", "n8n_webhook"):
        return await _dispatch_webhook(consumer, event)
    if ctype in ("conductor", "conductor_state_update"):
        return await _dispatch_state_update(consumer, event)
    if ctype in ("direct", "direct_action"):
        return await _dispatch_direct(consumer, event)
    return False, f"unknown consumer type: {ctype}"


# --- DLQ operations ---

def dlq_add(event_id: str, event: dict[str, Any], target: str, reason: str) -> None:
    expiry = datetime.now(timezone.utc).timestamp() + DLQ_RETENTION_DAYS * 86400
    expiry_iso = datetime.fromtimestamp(expiry, tz=timezone.utc).isoformat()
    with closing(db_connect()) as conn:
        conn.execute(
            """
            INSERT OR REPLACE INTO dlq (event_id, event_category, event_type, event_payload,
                target_consumer, failure_reason, retry_count, first_failure_timestamp,
                status, expiry_timestamp, correlation_id)
            VALUES (?, ?, ?, ?, ?, ?, 0, ?, 'pending', ?, ?)
            """,
            (
                event_id,
                event.get("category", ""),
                event.get("type", ""),
                json.dumps(event),
                target,
                reason,
                datetime.now(timezone.utc).isoformat(),
                expiry_iso,
                event.get("correlation_id"),
            ),
        )
        conn.commit()
    _state["metrics"]["events_dlq_total"] += 1


def dlq_list(status: str | None = None, limit: int = 100) -> list[dict[str, Any]]:
    with closing(db_connect()) as conn:
        if status:
            rows = conn.execute(
                "SELECT * FROM dlq WHERE status = ? ORDER BY first_failure_timestamp DESC LIMIT ?",
                (status, limit),
            ).fetchall()
        else:
            rows = conn.execute(
                "SELECT * FROM dlq ORDER BY first_failure_timestamp DESC LIMIT ?",
                (limit,),
            ).fetchall()
        return [dict(r) for r in rows]


async def dlq_replay(event_id: str) -> tuple[bool, str]:
    with closing(db_connect()) as conn:
        row = conn.execute("SELECT * FROM dlq WHERE event_id = ?", (event_id,)).fetchone()
        if not row:
            return False, "not found"
        # No retry-budget check here: the automatic worker stops at DLQ_MAX_RETRIES
        # (it selects only pending/retrying rows under the budget). A manual or bulk
        # replay is an operator decision and may re-deliver an exhausted entry.
        event = json.loads(row["event_payload"])
        target = json.loads(row["target_consumer"]) if row["target_consumer"].startswith("{") else {"type": row["target_consumer"]}
    ok, reason = await dispatch_to_consumer(target, event)
    with closing(db_connect()) as conn:
        if ok:
            conn.execute(
                "UPDATE dlq SET status = 'replayed', last_retry_timestamp = ?, retry_count = retry_count + 1 WHERE event_id = ?",
                (datetime.now(timezone.utc).isoformat(), event_id),
            )
        else:
            new_count = row["retry_count"] + 1
            new_status = "exhausted" if new_count >= DLQ_MAX_RETRIES else "retrying"
            conn.execute(
                "UPDATE dlq SET status = ?, last_retry_timestamp = ?, retry_count = ?, failure_reason = ? WHERE event_id = ?",
                (new_status, datetime.now(timezone.utc).isoformat(), new_count, reason, event_id),
            )
        conn.commit()
    return ok, reason


async def dlq_purge_aged() -> int:
    """Remove entries past expiry. Returns count purged."""
    with closing(db_connect()) as conn:
        cur = conn.execute("DELETE FROM dlq WHERE expiry_timestamp < ?", (datetime.now(timezone.utc).isoformat(),))
        conn.commit()
        return cur.rowcount


async def _dlq_retry_worker() -> None:
    """Background: every DLQ_RETRY_INTERVAL_SECONDS, retry entries under the retry budget (no backoff)."""
    while True:
        try:
            await asyncio.sleep(DLQ_RETRY_INTERVAL_SECONDS)
            with closing(db_connect()) as conn:
                rows = conn.execute(
                    "SELECT event_id, retry_count FROM dlq WHERE status IN ('pending','retrying') AND retry_count < ? LIMIT 50",
                    (DLQ_MAX_RETRIES,),
                ).fetchall()
            for row in rows:
                await dlq_replay(row["event_id"])
            await dlq_purge_aged()
        except asyncio.CancelledError:
            return
        except Exception as exc:
            log.error("DLQ worker error: %s", exc)


# --- Retention (single writer: runs in this process only) ---

def current_prune_policy() -> retention.PrunePolicy:
    return retention.policy_from_config(_state.get("routes"), EVENT_DB_RETENTION_DAYS, EVENT_DB_MAX_SIZE_MB)


async def run_prune_now(dry_run: bool = False) -> dict[str, Any]:
    """Run one prune on a worker thread so the event loop keeps serving ingest.

    The worker uses the service's own connection factory, so it and the ingest
    path are connections of ONE process and SQLite serialises them itself.
    Raises retention.PruneBusy if a prune is already running.
    """
    result = await asyncio.to_thread(
        retention.run_prune,
        db_connect,
        DLQ_PATH,
        current_prune_policy(),
        archive_dir=Path(EVENT_ARCHIVE_DIR) if EVENT_ARCHIVE_DIR else None,
        archive_retention_days=EVENT_ARCHIVE_RETENTION_DAYS,
        dry_run=dry_run,
        batch_rows=PRUNE_BATCH_ROWS,
    )
    if not dry_run:
        _state["last_prune"] = result
    log.info("prune: %s", result["summary"])
    if result["over_cap"]:
        log.warning("prune: database still over the size cap after %d passes", retention.MAX_TRIM_ITERATIONS)
    return result


async def _prune_worker() -> None:
    """Background: enforce retention every PRUNE_INTERVAL_SECONDS."""
    try:
        await asyncio.sleep(PRUNE_INITIAL_DELAY_SECONDS)
    except asyncio.CancelledError:
        return
    while True:
        try:
            await run_prune_now()
        except asyncio.CancelledError:
            return
        except retention.PruneBusy:
            log.info("prune: skipped scheduled run, another prune is running")
        except Exception as exc:
            log.error("Prune worker error: %s", exc)
        try:
            await asyncio.sleep(PRUNE_INTERVAL_SECONDS)
        except asyncio.CancelledError:
            return


# --- Routing log (REQ-ED-012) ---

def log_routing_decision(
    event_id: str,
    correlation_id: str | None,
    category: str,
    event_type: str,
    matched_rules: list[str],
    consumers: list[str],
    statuses: list[str],
    latency_ms: float,
    payload: dict[str, Any] | None = None,
) -> None:
    with closing(db_connect()) as conn:
        conn.execute(
            """
            INSERT INTO routing_log
                (event_id, correlation_id, category, type, matched_rules,
                 consumers_targeted, delivery_status, routing_latency_ms, timestamp, payload_json)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                event_id,
                correlation_id,
                category,
                event_type,
                json.dumps(matched_rules),
                json.dumps(consumers),
                json.dumps(statuses),
                latency_ms,
                datetime.now(timezone.utc).isoformat(),
                json.dumps(payload) if payload else None,
            ),
        )
        conn.commit()


# --- Core routing (REQ-ED-005 fire-and-forget, REQ-ED-013 100/sec) ---

async def route_event(event: IncomingEvent) -> dict[str, Any]:
    started = time.perf_counter()
    event_id = str(uuid.uuid4())
    correlation_id = event.correlation_id or str(uuid.uuid4())  # REQ-ED-014
    timestamp = event.timestamp or datetime.now(timezone.utc).isoformat()

    valid, reason = validate_event(event.category, event.type)
    if not valid:
        return {"event_id": event_id, "status": "rejected", "reason": reason}

    full_event = {
        "event_id": event_id,
        "category": event.category,
        "type": event.type,
        "payload": event.payload,
        "source": event.source,
        "timestamp": timestamp,
        "correlation_id": correlation_id,
    }

    rules = match_rules(event.category, event.type, event.payload)
    consumers_seen: list[str] = []
    statuses: list[str] = []
    matched_names: list[str] = []
    success_count = 0
    failure_count = 0

    for rule in rules:
        rule_name = rule.get("name", rule.get("event", "unnamed"))
        matched_names.append(rule_name)
        targets = rule.get("consumers") or rule.get("handlers") or []
        for consumer in targets:
            consumers_seen.append(f"{consumer.get('type', '?')}:{consumer.get('target') or consumer.get('url') or consumer.get('action', '?')}")
            if int(consumer.get("delay_seconds", 0)) > 0:
                bucket = schedule_delayed_dispatch(consumer, full_event, rule_name)
                success_count += 1
                statuses.append(f"delayed:{bucket}")
                continue
            ok, reason = await dispatch_to_consumer(consumer, full_event)
            if ok:
                success_count += 1
                statuses.append("ok")
            else:
                failure_count += 1
                statuses.append(f"fail:{reason}")
                # REQ-ED-004: failures → DLQ
                dlq_add(f"{event_id}#{consumers_seen[-1]}", full_event, json.dumps(consumer), reason)

    latency_ms = (time.perf_counter() - started) * 1000

    # metrics
    _state["metrics"]["events_received_total"] += 1
    _state["metrics"]["events_routed_total"] += 1 if success_count else 0
    cat_counts = _state["metrics"]["events_per_category"].setdefault(event.category, 0)
    _state["metrics"]["events_per_category"][event.category] = cat_counts + 1
    recent = _state["metrics"]["_recent_latencies"]
    recent.append(latency_ms)
    if len(recent) > 1000:
        del recent[: len(recent) - 1000]
    if recent:
        sorted_lat = sorted(recent)
        _state["metrics"]["p99_routing_latency_ms"] = sorted_lat[int(len(sorted_lat) * 0.99) - 1] if len(sorted_lat) > 1 else sorted_lat[0]

    log_routing_decision(event_id, correlation_id, event.category, event.type, matched_names, consumers_seen, statuses, latency_ms, event.payload)
    await _broadcast_ws(full_event | {"_routing": {"matched": matched_names, "consumers": consumers_seen, "statuses": statuses, "latency_ms": round(latency_ms, 2)}})

    return {
        "event_id": event_id,
        "correlation_id": correlation_id,
        "status": "routed" if success_count else "no_handlers" if not rules else "all_failed",
        "matched_rules": matched_names,
        "consumers_targeted": len(consumers_seen),
        "successes": success_count,
        "failures": failure_count,
        "latency_ms": round(latency_ms, 2),
    }


# --- Workflow health (REQ-ED-007, REQ-ED-008) ---

def workflow_health_summary() -> dict[str, Any]:
    workflows = _state.get("registry", {}).get("workflows", {})
    out: dict[str, Any] = {"workflows": [], "aggregate": {}}
    with closing(db_connect()) as conn:
        for name, meta in workflows.items():
            row = conn.execute("SELECT * FROM workflow_health WHERE workflow_name = ?", (name,)).fetchone()
            health = dict(row) if row else {
                "workflow_name": name,
                "last_status": "unknown",
                "last_run_timestamp": None,
                "success_count_24h": 0,
                "failure_count_24h": 0,
                "avg_latency_ms": 0,
                "sla_breaches_24h": 0,
            }
            total = health["success_count_24h"] + health["failure_count_24h"]
            success_rate = (health["success_count_24h"] / total * 100) if total else 0
            out["workflows"].append({
                **health,
                "sla_minutes": meta.get("sla_minutes"),
                "priority": meta.get("priority"),
                "schedule": meta.get("schedule"),
                "success_rate_pct": round(success_rate, 1),
                "enabled": meta.get("enabled", True),
            })
        # aggregate
        agg = conn.execute(
            """
            SELECT COUNT(*) AS dlq_pending,
                   (SELECT COUNT(*) FROM routing_log WHERE timestamp > datetime('now','-24 hours')) AS events_24h,
                   (SELECT COUNT(*) FROM workflow_health WHERE sla_breaches_24h > 0) AS sla_violations
            FROM dlq WHERE status = 'pending'
            """
        ).fetchone()
        out["aggregate"] = dict(agg) if agg else {}
    return out


# --- WebSocket broadcast ---

async def _broadcast_ws(event: dict[str, Any]) -> None:
    if not _state["ws_clients"]:
        return
    message = json.dumps(event, default=str)
    dead: set[Any] = set()
    for ws in list(_state["ws_clients"]):
        try:
            await ws.send_text(message)
        except Exception:
            dead.add(ws)
    _state["ws_clients"].difference_update(dead)


# --- App lifecycle ---

@asynccontextmanager
async def lifespan(app: FastAPI):
    db_init()
    try:
        reload_configs(force=True)
    except OSError as exc:
        raise RuntimeError(f"the event router does not start, it cannot read its configuration: {exc}. Make the file "
                           "readable for the user the router runs as, or set EVENTS_DIR to the directory that holds "
                           "taxonomy.yaml.") from exc
    require_taxonomy()
    log.info("Loaded taxonomy: %d categories", len(_state["taxonomy"].get("categories", {})))
    log.info("Loaded routes: %d rules", len(_state["routes"].get("routes", []) + _state["routes"].get("rules", [])))
    log.info("Loaded registry: %d workflows", len(_state["registry"].get("workflows", {})))
    watcher = asyncio.create_task(_config_watcher())
    retrier = asyncio.create_task(_dlq_retry_worker())
    delayer = asyncio.create_task(_delayed_dispatch_worker())
    pruner = asyncio.create_task(_prune_worker()) if PRUNE_INTERVAL_SECONDS > 0 else None
    yield
    watcher.cancel()
    retrier.cancel()
    delayer.cancel()
    if pruner is not None:
        pruner.cancel()


app = FastAPI(title="Event Router", version=__version__, lifespan=lifespan)


@app.exception_handler(RequestValidationError)
async def _request_validation_error(request: Request, exc: RequestValidationError) -> JSONResponse:
    """FastAPI's own 422 response, made renderable when the echoed input holds a lone
    surrogate or a non-finite number (rendering it would otherwise raise and turn the
    422 into a 500). For every other input the body is byte-identical to FastAPI's.

    Input nested too deeply to echo (encoding it exceeds the recursion limit; the JSON
    parser accepts far deeper documents) is left out of the errors instead, so the
    caller still gets the 422 and its messages.
    """
    errors = exc.errors()
    try:
        return JSONResponse(status_code=422, content={"detail": _json_safe(jsonable_encoder(errors))})
    except RecursionError:
        slim = [{key: value for key, value in error.items() if key != "input"} for error in errors]
        return JSONResponse(status_code=422, content={"detail": _json_safe(jsonable_encoder(slim))})

# Strong references to in-flight background routing tasks. Without this the
# event loop may garbage-collect a task that nothing else holds, which drops
# the event just as surely as cancelling it did.
_INFLIGHT: set[asyncio.Task] = set()

# Shared-secret gate.
#
# Every route below was reachable unauthenticated: anyone able to reach the
# port could inject arbitrary events into the routing fabric or subscribe to
# the live event stream and read everything flowing through it.
#
# Send the token as `Authorization: Bearer <token>` or `X-Router-Token`.
# Unset token => the service refuses everything (fail closed).
EVENT_ROUTER_TOKEN = os.environ.get("EVENT_ROUTER_TOKEN", "")
# Optional separate secret for /admin/* (prune). When set, ONLY it opens /admin/*, so a
# sender that holds just the ingest token cannot delete data. When unset, /admin/*
# accepts EVENT_ROUTER_TOKEN.
EVENT_ROUTER_ADMIN_TOKEN = os.environ.get("EVENT_ROUTER_ADMIN_TOKEN", "")
_PUBLIC_PATHS = {"/health", "/metrics"}
# A browser cannot send the header; app/signin.py gives it a form and a session cookie.
SIGNIN = BrowserSignin("event-router", "Event Router", "EVENT_ROUTER_TOKEN", enabled=signin_enabled())


def _token_ok(presented: str, expected: str | None = None) -> bool:
    expected = EVENT_ROUTER_TOKEN if expected is None else expected
    # Compared as UTF-8 bytes: compare_digest raises TypeError on a str with non-ASCII
    # characters, which a client can send in a header (an unauthenticated 500).
    return bool(presented) and bool(expected) and _hmac.compare_digest(
        presented.encode("utf-8", "surrogateescape"), expected.encode("utf-8", "surrogateescape"))


@app.middleware("http")
async def require_router_token(request: Request, call_next):
    if request.url.path in _PUBLIC_PATHS or request.url.path.startswith("/static/"):
        return await call_next(request)
    if not EVENT_ROUTER_TOKEN:
        return JSONResponse(
            {"detail": "EVENT_ROUTER_TOKEN is not set; the router refuses requests until it is configured."},
            status_code=503,
        )
    header = request.headers.get("authorization", "")
    presented = (header[7:] if header.lower().startswith("bearer ") else "") or request.headers.get("x-router-token", "")
    expected = EVENT_ROUTER_TOKEN
    if request.url.path.startswith("/admin/") and EVENT_ROUTER_ADMIN_TOKEN:
        expected = EVENT_ROUTER_ADMIN_TOKEN
    # A session holds EVENT_ROUTER_TOKEN. Where only another token opens the route, a form cannot help.
    if not presented and expected == EVENT_ROUTER_TOKEN:
        return await SIGNIN.answer(request, os.fsencode(expected), call_next)
    if not _token_ok(presented, expected):
        return JSONResponse({"detail": "Unauthorized"}, status_code=401)
    return await call_next(request)

# Static + templates
STATIC_DIR = Path(__file__).parent / "static"
TEMPLATES_DIR = Path(__file__).parent / "templates"
STATIC_DIR.mkdir(parents=True, exist_ok=True)
TEMPLATES_DIR.mkdir(parents=True, exist_ok=True)
app.mount("/static", StaticFiles(directory=str(STATIC_DIR)), name="static")
templates = Jinja2Templates(directory=str(TEMPLATES_DIR))


# --- API endpoints ---

@app.get("/health")
async def health() -> JSONResponse:
    """health/v1 (app/health_v1.py). The router's own store is required; taxonomy, routes and
    consumer deliveries are optional. The fields before health/v1 stay for older readers."""
    checks = []
    dlq_pending: int | None = None
    try:
        dlq_pending = _dlq_pending_count_strict()
        checks.append(health_v1.check("store", "ok", "routing log and dead-letter queue readable"))
    except sqlite3.Error as exc:
        checks.append(health_v1.check("store", "down", type(exc).__name__))
    categories = len((_state.get("taxonomy") or {}).get("categories") or {})
    checks.append(health_v1.check("taxonomy", "ok", f"{categories} categories") if categories else
                  health_v1.check("taxonomy", "off", "not configured; every event is refused"))
    routes = _state.get("routes") or {}
    rules = len(routes.get("routes") or routes.get("rules") or [])
    checks.append(health_v1.check("routes", "ok", f"{rules} rules") if rules else
                  health_v1.check("routes", "off", "not configured"))
    if dlq_pending is None:
        checks.append(health_v1.check("deliveries", "off", "store unreadable"))
    elif dlq_pending:
        checks.append(health_v1.check("deliveries", "degraded", f"{dlq_pending} deliveries pending retry"))
    else:
        checks.append(health_v1.check("deliveries", "ok", "0 deliveries pending retry"))
    body, code = health_v1.document("event-router", __version__, checks, extra={
        "uptime_seconds": round(time.time() - _state["metrics"]["started_at"], 1),
        "taxonomy_loaded": bool(_state["taxonomy"]),
        "routes_loaded": bool(_state["routes"]),
        "registry_loaded": bool(_state["registry"]),
        "events_received_total": _state["metrics"]["events_received_total"],
        "dlq_pending": dlq_pending or 0,
    })
    return JSONResponse(body, status_code=code, headers=health_v1.HEADERS)


def _dlq_pending_count_strict() -> int:
    """Raises sqlite3.Error when the store cannot be read (health reports it as down)."""
    with closing(db_connect()) as conn:
        row = conn.execute("SELECT COUNT(*) AS n FROM dlq WHERE status IN ('pending','retrying')").fetchone()
        return int(row["n"]) if row else 0


def _dlq_pending_count() -> int:
    try:
        return _dlq_pending_count_strict()
    except sqlite3.OperationalError:
        return 0


@app.post("/events")
async def emit_event(event: IncomingEvent) -> JSONResponse:
    """Fire-and-forget event emission. Returns immediately after queueing for routing."""
    # Schedule routing as a background task (REQ-ED-005).
    #
    # asyncio.wait_for CANCELS the task it is waiting on when the timeout
    # fires, so any routing that took longer than 50ms was destroyed while
    # this endpoint returned 202 "queued" — the event was silently dropped.
    # asyncio.shield keeps the task running past the timeout, and a strong
    # reference prevents the loop from garbage-collecting it mid-flight.
    task = asyncio.create_task(route_event(event))
    _INFLIGHT.add(task)
    task.add_done_callback(_INFLIGHT.discard)
    try:
        result = await asyncio.wait_for(asyncio.shield(task), timeout=0.05)
        return JSONResponse(result, status_code=202)
    except asyncio.TimeoutError:
        # Still routing — genuinely fire-and-forget now, not cancelled.
        return JSONResponse({"status": "queued"}, status_code=202)


@app.post("/events/sync")
async def emit_event_sync(event: IncomingEvent) -> JSONResponse:
    """Synchronous emission — waits for routing decision (for testing)."""
    result = await route_event(event)
    return JSONResponse(result, status_code=200 if result["status"] in ("routed", "no_handlers") else 422)


@app.get("/events")
async def query_events(
    category: str | None = None,
    correlation_id: str | None = None,
    after_id: int | None = Query(default=None, ge=0, le=SQLITE_INT_MAX),
    limit: int = Query(default=100, ge=1, le=1000),
) -> dict[str, Any]:
    """Query the routing log.

    Without ``after_id``: newest first. With ``after_id``: rows whose id is greater,
    oldest first -- a stable cursor for consumers that tail the log (the runtime
    bridge) instead of opening the database file.
    """
    with closing(db_connect()) as conn:
        sql = "SELECT * FROM routing_log WHERE 1=1"
        params: list[Any] = []
        if category:
            sql += " AND category = ?"
            params.append(category)
        if correlation_id:
            sql += " AND correlation_id = ?"
            params.append(correlation_id)
        if after_id is not None:
            sql += " AND id > ? ORDER BY id ASC LIMIT ?"
            params.append(after_id)
        else:
            sql += " ORDER BY timestamp DESC LIMIT ?"
        params.append(limit)
        rows = conn.execute(sql, params).fetchall()
        return {"events": [dict(r) for r in rows], "count": len(rows)}


# --- Published contracts ---
#
# The JSON Schema for the events/v1 contract (contracts/README.md), served byte for byte
# as shipped so a consumer can compare its sha256 with the copy it vendored. Behind the
# router token like every other non-health route.
CONTRACTS_DIR = Path(__file__).resolve().parent.parent / "contracts"
EVENTS_V1_SCHEMA_FILE = "events-v1.schema.json"


@app.get("/contracts/events/v1")
async def contract_events_v1() -> Response:
    try:
        body = (CONTRACTS_DIR / EVENTS_V1_SCHEMA_FILE).read_bytes()
    except OSError:
        raise HTTPException(503, "events/v1 contract file is not installed") from None
    digest = hashlib.sha256(body).hexdigest()
    return Response(
        content=body,
        media_type="application/schema+json",
        headers={"ETag": f'"{digest}"', "X-Contract-SHA256": digest},
    )


@app.get("/events/{event_id}")
async def get_event(event_id: str) -> dict[str, Any]:
    with closing(db_connect()) as conn:
        row = conn.execute("SELECT * FROM routing_log WHERE event_id = ?", (event_id,)).fetchone()
        if not row:
            raise HTTPException(404, "event not found in routing log")
        return dict(row)


@app.get("/workflows")
async def list_workflows() -> dict[str, Any]:
    return workflow_health_summary()


@app.get("/workflows/{name}")
async def get_workflow(name: str) -> dict[str, Any]:
    summary = workflow_health_summary()
    for wf in summary["workflows"]:
        if wf["workflow_name"] == name:
            return wf
    raise HTTPException(404, "workflow not in registry")


# --- Workflow health write endpoint (HMAC-authenticated) ---

class WorkflowHealthUpdate(BaseModel):
    """Payload for POST /workflows/{name}/health.
    Body: {last_status, last_run_timestamp, success_count_24h, failure_count_24h,
           avg_latency_ms, sla_breaches_24h}.
    """
    last_status: str
    last_run_timestamp: str | None = None
    # SQLite INTEGER is int64: a larger value raised OverflowError at the insert (HTTP 500).
    success_count_24h: int = Field(default=0, ge=SQLITE_INT_MIN, le=SQLITE_INT_MAX)
    failure_count_24h: int = Field(default=0, ge=SQLITE_INT_MIN, le=SQLITE_INT_MAX)
    avg_latency_ms: float = 0.0
    sla_breaches_24h: int = Field(default=0, ge=SQLITE_INT_MIN, le=SQLITE_INT_MAX)

    @field_validator("last_run_timestamp", "avg_latency_ms")
    @classmethod
    def _encodable(cls, v: Any) -> Any:
        problem = _unencodable(v)
        if problem:
            raise ValueError(problem)
        return v

    @field_validator("last_status")
    @classmethod
    def _valid_status(cls, v: str) -> str:
        if v not in ("success", "failure", "running", "unknown"):
            raise ValueError("last_status must be one of: success, failure, running, unknown")
        return v


def _verify_hmac(payload_bytes: bytes, signature_header: str, secret: str) -> bool:
    """Constant-time HMAC verification. Returns False on any malformed input."""
    if not signature_header or not secret:
        return False
    # Accept "sha256=HEX" or just "HEX"
    sig = signature_header.split("=", 1)[1] if "=" in signature_header else signature_header
    try:
        expected = _hmac.new(secret.encode(), payload_bytes, hashlib.sha256).hexdigest()
        return _hmac.compare_digest(expected, sig.strip())
    except (TypeError, ValueError):
        return False


@app.post("/workflows/{name}/health")
async def upsert_workflow_health(name: str, request: Request) -> dict[str, Any]:
    """Upsert a workflow's health row. HMAC-SHA256 required.

    Caller computes `signature = hex(hmac_sha256(secret, raw_body))` and sends it as
    `X-Workflow-Health-Signature: sha256=<hex>` or just `<hex>`.
    Secret lives in the WORKFLOW_HEALTH_HMAC_SECRET env var on the server.
    """
    secret = os.environ.get("WORKFLOW_HEALTH_HMAC_SECRET", "")
    if not secret:
        raise HTTPException(503, "workflow_health endpoint disabled — WORKFLOW_HEALTH_HMAC_SECRET not set")

    raw = await request.body()
    signature = request.headers.get("x-workflow-health-signature", "")
    if not _verify_hmac(raw, signature, secret):
        raise HTTPException(401, "invalid or missing HMAC signature")

    try:
        body = json.loads(raw.decode())
        update = WorkflowHealthUpdate(**body)
    except RecursionError:
        raise HTTPException(400, "invalid payload: nested too deeply") from None
    except (json.JSONDecodeError, ValueError, TypeError) as exc:
        raise HTTPException(400, f"invalid payload: {exc}")

    # Caller must reference a name that exists in the registry — guards against typos.
    registry_workflows = set((_state.get("registry") or {}).get("workflows", {}).keys())
    if name not in registry_workflows:
        raise HTTPException(404, f"workflow '{name}' not in registry")

    with closing(db_connect()) as conn:
        conn.execute(
            """INSERT INTO workflow_health
               (workflow_name, last_status, last_run_timestamp, success_count_24h,
                failure_count_24h, avg_latency_ms, sla_breaches_24h)
               VALUES (?, ?, ?, ?, ?, ?, ?)
               ON CONFLICT(workflow_name) DO UPDATE SET
                 last_status = excluded.last_status,
                 last_run_timestamp = excluded.last_run_timestamp,
                 success_count_24h = excluded.success_count_24h,
                 failure_count_24h = excluded.failure_count_24h,
                 avg_latency_ms = excluded.avg_latency_ms,
                 sla_breaches_24h = excluded.sla_breaches_24h
            """,
            (
                name,
                update.last_status,
                update.last_run_timestamp,
                update.success_count_24h,
                update.failure_count_24h,
                update.avg_latency_ms,
                update.sla_breaches_24h,
            ),
        )
        conn.commit()

    return {"updated": True, "workflow_name": name, "last_status": update.last_status}


@app.get("/dlq")
async def list_dlq(status: str | None = None,
                   limit: int = Query(default=100, ge=SQLITE_INT_MIN, le=1000)) -> dict[str, Any]:
    return {"entries": dlq_list(status=status, limit=limit), "pending": _dlq_pending_count()}


@app.post("/dlq/{event_id}/replay")
async def replay_dlq_one(event_id: str) -> dict[str, Any]:
    ok, reason = await dlq_replay(event_id)
    return {"event_id": event_id, "replayed": ok, "reason": reason}


@app.post("/dlq/replay")
async def replay_dlq_bulk(category: str | None = None, since: str | None = None) -> dict[str, Any]:
    with closing(db_connect()) as conn:
        sql = "SELECT event_id FROM dlq WHERE status IN ('pending','retrying','exhausted')"
        params: list[Any] = []
        if category:
            sql += " AND event_category = ?"
            params.append(category)
        if since:
            sql += " AND first_failure_timestamp >= ?"
            params.append(since)
        rows = conn.execute(sql, params).fetchall()
    replayed = 0
    failed = 0
    for r in rows:
        ok, _ = await dlq_replay(r["event_id"])
        if ok:
            replayed += 1
        else:
            failed += 1
    return {"replayed": replayed, "failed": failed, "total": len(rows)}


@app.post("/reload")
async def reload_now() -> dict[str, Any]:
    """REQ-ED-010: hot reload routing rules without restart."""
    changed = reload_configs(force=True)
    return {"reloaded": list(changed.keys())}


@app.post("/admin/prune")
async def admin_prune(dry_run: bool = False) -> JSONResponse:
    """Enforce DB retention now (the only supported way to prune from outside).

    Authenticated by EVENT_ROUTER_ADMIN_TOKEN when set, else EVENT_ROUTER_TOKEN.
    409 when a prune is already running.
    """
    try:
        result = await run_prune_now(dry_run=dry_run)
    except retention.PruneBusy:
        return JSONResponse({"detail": "a prune is already running"}, status_code=409)
    return JSONResponse(result, status_code=200)


@app.get("/admin/prune")
async def admin_prune_status() -> dict[str, Any]:
    """Policy in force, scheduler settings, and the last real (non-dry-run) result."""
    return {
        "policy": current_prune_policy().as_dict(),
        "interval_seconds": PRUNE_INTERVAL_SECONDS,
        "last_prune": _state.get("last_prune"),
    }


@app.get("/metrics")
async def metrics() -> dict[str, Any]:
    m = _state["metrics"]
    return {
        "events_received_total": m["events_received_total"],
        "events_routed_total": m["events_routed_total"],
        "events_dlq_total": m["events_dlq_total"],
        "events_per_category": m["events_per_category"],
        "p99_routing_latency_ms": round(m["p99_routing_latency_ms"], 2),
        "dlq_pending": _dlq_pending_count(),
        "uptime_seconds": round(time.time() - m["started_at"], 1),
        "last_reload_timestamp": m["last_reload"],
        "ws_clients": len(_state["ws_clients"]),
    }


@app.websocket("/ws")
async def ws_endpoint(ws: WebSocket) -> None:
    # HTTP middleware does not run for websocket handshakes, so the token is
    # checked here. Without it, anyone reaching the port could subscribe to
    # the live stream and read every event flowing through the router.
    if not EVENT_ROUTER_TOKEN:
        await ws.close(code=1011, reason="EVENT_ROUTER_TOKEN not configured")
        return
    presented = (
        ws.headers.get("x-router-token")
        or (ws.headers.get("authorization", "")[7:]
            if ws.headers.get("authorization", "").lower().startswith("bearer ") else "")
        or ws.query_params.get("token", "")
    )
    by_session = not presented and SIGNIN.socket_ok(ws, os.fsencode(EVENT_ROUTER_TOKEN))
    if not by_session and not _token_ok(presented):
        await ws.close(code=1008, reason="Unauthorized")
        return
    await ws.accept()
    _state["ws_clients"].add(ws)
    if by_session:
        try:
            await SIGNIN.hold(ws, os.fsencode(EVENT_ROUTER_TOKEN))
        finally:
            _state["ws_clients"].discard(ws)
        return
    try:
        while True:
            await ws.receive_text()  # Keepalive
    except WebSocketDisconnect:
        _state["ws_clients"].discard(ws)


@app.get("/", response_class=HTMLResponse)
async def dashboard(request: Request):
    # Starlette 1.x takes the request first; the older (name, {"request": ...}) form fails.
    return templates.TemplateResponse(request, "dashboard.html", {})
