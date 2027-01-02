"""Input the router cannot store or re-send as UTF-8 JSON is refused at the edge.

JSON lets a request spell a lone UTF-16 surrogate as an escape (``"\\ud800"``) and a
number that is not finite (``NaN``, ``Infinity``, or ``1e400``, which overflows).
Python accepts both, but neither has a UTF-8 JSON form: before this fix a surrogate in
category, type or correlation_id crashed the routing-log insert (HTTP 500), one in source,
timestamp or payload crashed the webhook body, and a 422 that echoed either one crashed
while rendering. These tests pin:

- every event field, payload values, payload keys and nested payloads are refused with
  a 422 that names the field and never repeats the bad value, and nothing is stored;
- an ordinary 422 body is byte-identical to FastAPI's;
- the HMAC workflow-health endpoint refuses the same input with its usual 400;
- rows already in the database cannot poison the pull API (GET /events?after_id=) or the
  dead-letter retry loop.
"""

from __future__ import annotations

import asyncio
import hashlib
import hmac
import json
import sqlite3
import sys
from pathlib import Path
from typing import Any

import httpx
import pytest

REPO = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO))

TOKEN = "EXAMPLE-encoding-token"
HMAC_SECRET = "EXAMPLE-encoding-hmac"
AUTH = {"Authorization": f"Bearer {TOKEN}", "Content-Type": "application/json"}
HIGH = "\\ud800"  # JSON escapes, so the request body itself is plain ASCII
LOW = "\\udfff"


class ASGIClient:
    """Synchronous in-process calls (httpx ASGITransport, no lifespan) on one event loop,
    which also runs routing tasks POST /events leaves in the background."""

    def __init__(self, main) -> None:
        self._main = main
        self._loop = asyncio.new_event_loop()
        self._client = httpx.AsyncClient(
            transport=httpx.ASGITransport(app=main.app, raise_app_exceptions=False), base_url="http://router"
        )

    def get(self, url: str, **kwargs: Any) -> httpx.Response:
        return self._loop.run_until_complete(self._client.get(url, **kwargs))

    def post(self, url: str, **kwargs: Any) -> httpx.Response:
        return self._loop.run_until_complete(self._client.post(url, **kwargs))

    def run(self, coro):
        return self._loop.run_until_complete(coro)

    def close(self) -> None:
        pending = list(self._main._INFLIGHT)
        if pending:
            self._loop.run_until_complete(asyncio.gather(*pending, return_exceptions=True))
        self._loop.run_until_complete(self._client.aclose())
        self._loop.close()


@pytest.fixture()
def router(tmp_path, monkeypatch):
    monkeypatch.setenv("DLQ_PATH", str(tmp_path / "encoding.sqlite"))
    monkeypatch.setenv("EVENTS_DIR", str(tmp_path))
    monkeypatch.setenv("EVENT_ROUTER_TOKEN", TOKEN)
    monkeypatch.setenv("WORKFLOW_HEALTH_HMAC_SECRET", HMAC_SECRET)
    monkeypatch.delenv("EVENT_ROUTER_ADMIN_TOKEN", raising=False)
    for mod in list(sys.modules):
        if mod == "app" or mod.startswith("app."):
            del sys.modules[mod]
    from app import main

    main.db_init()
    main._state["taxonomy"] = {"categories": {"session": {}}}
    main._state["routes"] = {"routes": [
        {"name": "catch-all", "event": "*", "handlers": [{"type": "direct", "action": "log_event"}]},
    ]}
    main._state["registry"] = {"workflows": {"nightly": {}}}
    client = ASGIClient(main)
    yield main, client, tmp_path / "encoding.sqlite"
    client.close()


def _rows(db: Path, table: str = "routing_log") -> int:
    with sqlite3.connect(db) as conn:
        return conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]


BASE = '"category":"session","type":"start","source":"hook"'

BAD_EVENTS = [
    pytest.param('{"category":"session' + HIGH + '","type":"start","source":"hook"}', "category", id="category"),
    pytest.param('{"category":"session","type":"start' + HIGH + '","source":"hook"}', "type", id="type"),
    pytest.param('{"category":"session","type":"start","source":"hook' + HIGH + '"}', "source", id="source"),
    pytest.param('{' + BASE + ',"timestamp":"2026-12-11T00:00:00' + HIGH + 'Z"}', "timestamp", id="timestamp"),
    pytest.param('{' + BASE + ',"correlation_id":"c' + HIGH + '"}', "correlation_id", id="correlation-id"),
    pytest.param('{' + BASE + ',"payload":{"k":"' + HIGH + '"}}', "payload", id="payload-value"),
    pytest.param('{' + BASE + ',"payload":{"k":"' + LOW + '"}}', "payload", id="payload-low-surrogate"),
    pytest.param('{' + BASE + ',"payload":{"k' + HIGH + '":1}}', "payload", id="payload-key"),
    pytest.param('{' + BASE + ',"payload":{"a":[1,{"b":["' + HIGH + '"]}]}}', "payload", id="payload-nested"),
    pytest.param('{' + BASE + ',"payload":{"x":NaN}}', "payload", id="nan"),
    pytest.param('{' + BASE + ',"payload":{"x":Infinity}}', "payload", id="infinity"),
    pytest.param('{' + BASE + ',"payload":{"x":[-Infinity]}}', "payload", id="minus-infinity"),
    pytest.param('{' + BASE + ',"payload":{"x":1e400}}', "payload", id="overflow-to-infinity"),
]


@pytest.mark.parametrize("route", ["/events/sync", "/events"])
@pytest.mark.parametrize("body,field", BAD_EVENTS)
def test_unencodable_event_is_a_clear_422_and_is_not_stored(router, route, body, field):
    _, client, db = router
    resp = client.post(route, content=body, headers=AUTH)
    assert resp.status_code == 422, resp.text
    errors = resp.json()["detail"]
    mine = [e for e in errors if e["loc"] == ["body", field]]
    assert mine, errors
    assert "surrogate" in mine[0]["msg"] or "not finite" in mine[0]["msg"]
    assert "\\ud800" not in mine[0]["msg"] and "\\udfff" not in mine[0]["msg"], "the message must not echo the value"
    assert _rows(db) == 0


def test_nested_payload_message_names_the_path(router):
    _, client, _ = router
    resp = client.post("/events/sync", content='{' + BASE + ',"payload":{"a":[1,{"b":"' + HIGH + '"}]}}',
                       headers=AUTH)
    assert resp.status_code == 422
    assert '["a"][1]["b"]' in resp.json()["detail"][0]["msg"]


def test_a_422_that_echoes_bad_input_still_renders(router):
    # Missing category: FastAPI echoes the whole body, NaN and surrogate included.
    _, client, _ = router
    body = '{"type":"start","source":"hook","payload":{"x":NaN,"y":"' + HIGH + '"}}'
    resp = client.post("/events/sync", content=body, headers=AUTH)
    assert resp.status_code == 422
    missing = [e for e in resp.json()["detail"] if e["type"] == "missing"]
    assert missing and missing[0]["input"]["payload"] == {"x": "nan", "y": "\\ud800"}


def test_ordinary_422_body_is_unchanged(router):
    _, client, _ = router
    resp = client.post("/events/sync", content='{"category":"a.b","type":"t","source":"s"}', headers=AUTH)
    assert resp.status_code == 422
    assert resp.content == (
        b'{"detail":[{"type":"value_error","loc":["body","category"],"msg":"Value error, category must be a '
        b'non-empty taxonomy key without dots","input":"a.b","ctx":{"error":{}}}]}'
    )


def test_valid_non_ascii_text_is_still_accepted(router):
    _, client, db = router
    body = {"category": "session", "type": "start", "source": "hook", "correlation_id": "c-ünï-😀",
            "payload": {"emoji": "😀", "k€y": ["日本"], "n": 1.5}}
    resp = client.post("/events/sync", json=body, headers=AUTH)
    assert resp.status_code == 200, resp.text
    row = client.get(f"/events/{resp.json()['event_id']}", headers=AUTH).json()
    assert row["correlation_id"] == "c-ünï-😀"
    assert json.loads(row["payload_json"]) == body["payload"]
    assert _rows(db) == 1


def _signed(body: str) -> dict[str, str]:
    sig = hmac.new(HMAC_SECRET.encode(), body.encode(), hashlib.sha256).hexdigest()
    return {**AUTH, "X-Workflow-Health-Signature": sig}


@pytest.mark.parametrize("body", [
    pytest.param('{"last_status":"success","last_run_timestamp":"' + HIGH + '"}', id="surrogate-timestamp"),
    pytest.param('{"last_status":"success","avg_latency_ms":NaN}', id="nan-latency"),
])
def test_workflow_health_refuses_unencodable_input(router, body):
    _, client, db = router
    resp = client.post("/workflows/nightly/health", content=body, headers=_signed(body))
    assert resp.status_code == 400, resp.text
    assert "invalid payload" in resp.json()["detail"]
    assert _rows(db, "workflow_health") == 0


# --- Rows already stored ---

_INSERT = ("INSERT INTO routing_log (event_id, correlation_id, category, type, matched_rules,"
           " consumers_targeted, delivery_status, routing_latency_ms, timestamp, payload_json)"
           " VALUES (?, ?, 'session', 'start', '[]', '[]', '[]', 1.0, ?, ?)")


def test_stored_rows_cannot_poison_the_pull_api(router):
    _, client, db = router
    with sqlite3.connect(db) as conn:
        # A payload with a lone surrogate, as json.dumps stored it before the fix (ASCII escape).
        conn.execute(_INSERT, ("e1", "c1", "2026-12-11T00:00:00+00:00", json.dumps({"k": "\ud800"})))
        # Invalid UTF-8 bytes in a text column, as another writer or damage could leave them.
        conn.execute(
            "INSERT INTO routing_log (event_id, correlation_id, category, type, matched_rules,"
            " consumers_targeted, delivery_status, routing_latency_ms, timestamp, payload_json)"
            " VALUES ('e2', CAST(X'6364eda080' AS TEXT), 'session', 'start', '[]', '[]', '[]', 1.0,"
            " '2026-12-11T00:00:01+00:00', NULL)"
        )
        conn.execute(_INSERT, ("e3", "c3", "2026-12-11T00:00:02+00:00", None))

    for after_id in (0, 1, 2):
        resp = client.get("/events", params={"after_id": after_id}, headers=AUTH)
        assert resp.status_code == 200, resp.text
        assert [r["event_id"] for r in resp.json()["events"]] == ["e1", "e2", "e3"][after_id:]
    assert client.get("/events", headers=AUTH).status_code == 200

    e1 = client.get("/events/e1", headers=AUTH).json()
    assert e1["payload_json"] == json.dumps({"k": "\ud800"})  # returned as stored
    e2 = client.get("/events/e2", headers=AUTH)
    assert e2.status_code == 200
    assert e2.json()["correlation_id"] == b"cd\xed\xa0\x80".decode("utf-8", "replace")  # U+FFFD


def _dlq_entry(conn, entry_id: str, event_json: str) -> None:
    conn.execute(
        "INSERT INTO dlq (event_id, event_category, event_type, event_payload, target_consumer,"
        " failure_reason, retry_count, first_failure_timestamp, status, expiry_timestamp)"
        " VALUES (?, 'session', 'start', ?, ?, 'earlier failure', 0, '2026-12-11T00:00:00+00:00',"
        " 'pending', '2099-01-01T00:00:00+00:00')",
        (entry_id, event_json, json.dumps({"type": "webhook", "url": "http://consumer.invalid/hook"})),
    )


def test_stored_dlq_entries_cannot_poison_the_retry_loop(router, monkeypatch):
    main, client, db = router
    delivered: list[bytes] = []

    def handler(request: httpx.Request) -> httpx.Response:
        delivered.append(request.content)
        return httpx.Response(200)

    real_client = httpx.AsyncClient
    monkeypatch.setattr(main.httpx, "AsyncClient",
                        lambda **kw: real_client(transport=httpx.MockTransport(handler), **kw))
    event = {"event_id": "x", "category": "session", "type": "start", "source": "s",
             "timestamp": "2026-12-11T00:00:00+00:00", "correlation_id": "c"}
    with sqlite3.connect(db) as conn:
        _dlq_entry(conn, "bad-surrogate", json.dumps(event | {"payload": {"k": "\ud800"}}))
        _dlq_entry(conn, "bad-nan", json.dumps(event | {"payload": {"x": float("nan")}}))
        _dlq_entry(conn, "good", json.dumps(event | {"payload": {"k": "v"}}))

    # One pass of the retry worker: replay every pending entry in order.
    for entry in ("bad-surrogate", "bad-nan", "good"):
        ok, reason = client.run(main.dlq_replay(entry))
        assert ok is (entry == "good"), reason
        if entry != "good":
            assert reason.startswith("event cannot be encoded as JSON")

    with sqlite3.connect(db) as conn:
        state = dict(conn.execute("SELECT event_id, status || ':' || retry_count FROM dlq").fetchall())
    assert state == {"bad-surrogate": "retrying:1", "bad-nan": "retrying:1", "good": "replayed:1"}
    assert len(delivered) == 1


# --- Resource use and integer range ---

def test_validator_memory_stays_below_the_input_size(router):
    """Deep and wide payloads must not make the walk build a path string per element."""
    import tracemalloc

    main, _, _ = router
    payload: Any = [0] * 200_000
    for _ in range(900):
        payload = {"k" * 76: payload}
    tracemalloc.start()
    try:
        assert main._unencodable(payload) is None
        _, peak = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()
    assert peak < 5_000_000, f"validator peak {peak} bytes"


def test_problem_deep_in_a_wide_payload_is_found_with_its_path(router):
    main, _, _ = router
    payload: Any = [0] * 1000 + [{"x": float("inf")}]
    for _ in range(3):
        payload = {"lvl": payload}
    assert main._unencodable(payload) == \
        'contains a number that is not finite (NaN or Infinity) at ["lvl"]["lvl"]["lvl"][1000]["x"]'


@pytest.mark.parametrize("leaf", ['"' + HIGH + '"', "NaN"])
@pytest.mark.parametrize("depth", [500, 2000, 9000])
def test_deeply_nested_bad_payload_is_still_a_422(router, leaf, depth):
    """Echoing input nested past the recursion limit used to fail rendering the 422."""
    _, client, db = router
    body = '{' + BASE + ',"payload":{"p":' + "[" * depth + leaf + "]" * depth + "}}"
    resp = client.post("/events/sync", content=body, headers=AUTH)
    assert resp.status_code == 422, resp.text[:200]
    assert resp.json()["detail"][0]["loc"] == ["body", "payload"]
    assert _rows(db) == 0


def test_deeply_nested_payload_with_an_ordinary_error_is_a_422(router):
    _, client, _ = router
    body = '{"category":"session","type":"start","payload":{"p":' + "[" * 2000 + "1" + "]" * 2000 + "}}"
    resp = client.post("/events/sync", content=body, headers=AUTH)
    assert resp.status_code == 422
    assert [e["loc"] for e in resp.json()["detail"]] == [["body", "source"]]


def test_dlq_limit_below_int64_is_a_422(router):
    _, client, _ = router
    assert client.get("/dlq", params={"limit": -(10**20)}, headers=AUTH).status_code == 422
    assert client.get("/dlq", params={"limit": -1}, headers=AUTH).status_code == 200  # unchanged


def test_non_ascii_bearer_is_a_401_not_a_500(router):
    _, client, _ = router
    resp = client.get("/events", headers=[(b"Authorization", b"Bearer \xe9")])
    assert resp.status_code == 401
    assert client.get("/events", headers=AUTH).status_code == 200


@pytest.mark.parametrize("after_id", [2**63, 10**30])
def test_after_id_beyond_int64_is_a_422(router, after_id):
    _, client, _ = router
    resp = client.get("/events", params={"after_id": after_id}, headers=AUTH)
    assert resp.status_code == 422, resp.text
    assert client.get("/events", params={"after_id": 2**63 - 1}, headers=AUTH).status_code == 200


@pytest.mark.parametrize("field", ["success_count_24h", "failure_count_24h", "sla_breaches_24h"])
@pytest.mark.parametrize("value", [2**63, -(2**63) - 1, 10**30])
def test_workflow_health_counts_beyond_int64_are_refused(router, field, value):
    _, client, db = router
    body = '{"last_status":"success","%s":%d}' % (field, value)
    resp = client.post("/workflows/nightly/health", content=body, headers=_signed(body))
    assert resp.status_code == 400, resp.text
    assert _rows(db, "workflow_health") == 0


def test_validator_memory_does_not_grow_with_sibling_containers(router):
    """The walk keeps one iterator per open container, not one entry per sibling."""
    import tracemalloc

    main, _, _ = router
    payload = {"p": [[]] * 1_000_000 + [{"x": "ok"}] * 1_000_000}
    tracemalloc.start()
    try:
        assert main._unencodable(payload) is None
        _, peak = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()
    assert peak < 1_000_000, f"validator peak {peak} bytes"


def test_workflow_health_body_nested_too_deeply_is_a_400(router):
    _, client, db = router
    body = '{"last_status":"success","x":' + "[" * 100_000 + "]" * 100_000 + "}"
    resp = client.post("/workflows/nightly/health", content=body, headers=_signed(body))
    assert resp.status_code == 400, resp.text[:200]
    assert resp.json()["detail"] == "invalid payload: nested too deeply"
    assert _rows(db, "workflow_health") == 0
