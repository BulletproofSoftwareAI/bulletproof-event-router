"""events/v1 contract (contracts/events-v1.schema.json, documented in contracts/README.md).

Every positive case is a real request sent to the app, or a real response the app
returned, validated against the published JSON Schema. Negative cases show what the
contract refuses, and for each one whether the router refuses it too or (being
lenient, unchanged for compatibility) still accepts it.

Also covers:
- the schema file is pinned by sha256: consumers vendor it by that hash, so an edit
  here must be a deliberate contract change;
- GET /contracts/events/v1 serves the file byte for byte, behind the router token;
- the conductor-kernel audit-event v1 envelope maps into events/v1 and back with
  nothing lost, through POST /events/sync and the routing log.
"""

from __future__ import annotations

import asyncio
import copy
import hashlib
import json
import sys
from pathlib import Path
from typing import Any

import httpx
import pytest
import yaml
from jsonschema import Draft202012Validator
from referencing import Registry, Resource

REPO = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO))

SCHEMA_PATH = REPO / "contracts" / "events-v1.schema.json"
SCHEMA_ID = "urn:bulletproof:contract:events:v1"
# Consumers vendor contracts/events-v1.schema.json and pin this digest. Changing the
# file changes the contract: update contracts/README.md and every consumer's copy.
EVENTS_V1_SHA256 = "8ddd2cb337d53ee2822d6734723ed58522f52d021e3b8287a09523bda4142134"
# sha256 of the canonical JSON (sorted keys, no whitespace) of conductor-kernel
# schemas/events/audit-event.schema.json at 672a8d1e (2026-11-06), embedded as
# $defs/kernel_audit_event_v1.
KERNEL_AUDIT_EVENT_V1_CANONICAL_SHA256 = "eb8d7de17562e7260e34129d29c9891cff3df81598f31b94540b367a6e8ae3e9"
KERNEL_AUDIT_EVENT_V1_ID = "https://schemas.conductor-kernel.example/events/audit-event.v1.schema.json"

TOKEN = "EXAMPLE-contract-token"
AUTH = {"Authorization": f"Bearer {TOKEN}"}
EXAMPLE_TAXONOMY = REPO / "config.example" / "taxonomy.yaml"

SCHEMA: dict[str, Any] = json.loads(SCHEMA_PATH.read_text(encoding="utf-8"))
REGISTRY = Registry().with_resource(SCHEMA_ID, Resource.from_contents(SCHEMA)).crawl()


def validator(definition: str | None = None, schema_uri: str = SCHEMA_ID) -> Draft202012Validator:
    """A validator for the root envelope, or for one named ``$defs`` entry."""
    ref = schema_uri if definition is None else f"{schema_uri}#/$defs/{definition}"
    return Draft202012Validator(
        {"$ref": ref}, registry=REGISTRY, format_checker=Draft202012Validator.FORMAT_CHECKER
    )


def errors(definition: str | None, instance: Any) -> list[str]:
    return [e.message for e in validator(definition).iter_errors(instance)]


def assert_valid(definition: str | None, instance: Any) -> None:
    found = errors(definition, instance)
    assert not found, f"{definition or 'envelope'} violates events/v1: {found}\n{json.dumps(instance, indent=1)}"


def canonical_sha256(obj: Any) -> str:
    return hashlib.sha256(
        json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    ).hexdigest()


class ASGIClient:
    """Synchronous calls into the app in-process (httpx ASGITransport, no lifespan), on one
    event loop that lives as long as the client, so routing tasks that POST /events leaves
    running in the background finish on it."""

    def __init__(self, main) -> None:
        self._main = main
        self._loop = asyncio.new_event_loop()
        self._client = httpx.AsyncClient(transport=httpx.ASGITransport(app=main.app), base_url="http://router")

    def get(self, url: str, **kwargs: Any) -> httpx.Response:
        return self._loop.run_until_complete(self._client.get(url, **kwargs))

    def post(self, url: str, **kwargs: Any) -> httpx.Response:
        return self._loop.run_until_complete(self._client.post(url, **kwargs))

    def close(self) -> None:
        pending = list(self._main._INFLIGHT)
        if pending:
            self._loop.run_until_complete(asyncio.gather(*pending))
        self._loop.run_until_complete(self._client.aclose())
        self._loop.close()


@pytest.fixture()
def router(tmp_path, monkeypatch):
    """The app with an isolated database, the example taxonomy, one catch-all rule and a
    token. Returns (module, client, delivered) where ``delivered`` collects every event
    dict handed to a consumer (the body a webhook consumer receives)."""
    monkeypatch.setenv("DLQ_PATH", str(tmp_path / "contract.sqlite"))
    monkeypatch.setenv("EVENTS_DIR", str(tmp_path))
    monkeypatch.setenv("EVENT_ROUTER_TOKEN", TOKEN)
    monkeypatch.delenv("EVENT_ROUTER_ADMIN_TOKEN", raising=False)
    for mod in list(sys.modules):
        if mod == "app" or mod.startswith("app."):
            del sys.modules[mod]
    from app import main

    main.db_init()
    main._state["taxonomy"] = yaml.safe_load(EXAMPLE_TAXONOMY.read_text(encoding="utf-8"))
    main._state["routes"] = {"routes": [
        {"name": "catch-all", "event": "*", "handlers": [{"type": "direct", "action": "log_event"}]},
        {"name": "lockdown-unimplemented", "event": "security.lockdown",
         "handlers": [{"type": "direct", "action": "notify_operator"}]},
    ]}
    delivered: list[dict[str, Any]] = []
    real_dispatch = main.dispatch_to_consumer

    async def recording_dispatch(consumer, event):
        delivered.append(copy.deepcopy(event))
        return await real_dispatch(consumer, event)

    monkeypatch.setattr(main, "dispatch_to_consumer", recording_dispatch)
    client = ASGIClient(main)
    yield main, client, delivered
    client.close()


# --- The schema itself ---

def test_schema_is_valid_json_schema_2020_12():
    Draft202012Validator.check_schema(SCHEMA)
    assert SCHEMA["$schema"] == "https://json-schema.org/draft/2020-12/schema"
    assert SCHEMA["$id"] == SCHEMA_ID


def test_schema_file_is_pinned_by_sha256():
    digest = hashlib.sha256(SCHEMA_PATH.read_bytes()).hexdigest()
    assert digest == EVENTS_V1_SHA256, (
        f"contracts/events-v1.schema.json changed (sha256 {digest}). Consumers vendor this file "
        "by hash: record the change in contracts/README.md, update EVENTS_V1_SHA256, and re-vendor "
        "it in every consumer."
    )


def test_embedded_kernel_audit_event_schema_is_kernel_v1_unchanged():
    embedded = SCHEMA["$defs"]["kernel_audit_event_v1"]
    assert embedded["$id"] == KERNEL_AUDIT_EVENT_V1_ID
    assert canonical_sha256(embedded) == KERNEL_AUDIT_EVENT_V1_CANONICAL_SHA256


# --- GET /contracts/events/v1 ---

def test_contract_endpoint_serves_the_file_byte_for_byte(router):
    _, client, _ = router
    resp = client.get("/contracts/events/v1", headers=AUTH)
    assert resp.status_code == 200
    assert resp.content == SCHEMA_PATH.read_bytes()
    assert resp.headers["content-type"].startswith("application/schema+json")
    assert resp.headers["x-contract-sha256"] == EVENTS_V1_SHA256
    assert resp.headers["etag"] == f'"{EVENTS_V1_SHA256}"'


def test_contract_endpoint_requires_the_router_token(router):
    _, client, _ = router
    assert client.get("/contracts/events/v1").status_code == 401
    assert client.get("/contracts/events/v1", headers={"Authorization": "Bearer wrong"}).status_code == 401


def test_contract_endpoint_reports_a_missing_file(router, tmp_path, monkeypatch):
    main, client, _ = router
    monkeypatch.setattr(main, "CONTRACTS_DIR", tmp_path / "no-contracts-here")
    resp = client.get("/contracts/events/v1", headers=AUTH)
    assert resp.status_code == 503
    assert "not installed" in resp.json()["detail"]


# --- Real requests and responses ---

VALID_REQUESTS = [
    pytest.param({"category": "session", "type": "start", "source": "hook"}, id="minimal"),
    pytest.param({
        "category": "agent", "type": "dispatch", "source": "conductor",
        "payload": {"agent": "builder", "task": "t-1", "step": 2},
        "timestamp": "2026-12-11T09:30:00.123456+00:00",
        "correlation_id": "corr-full-1",
    }, id="all-fields"),
    pytest.param({"category": "governance", "type": "gate.blocked.hard", "source": "critic",
                  "payload": {}, "timestamp": "2026-12-11T09:30:00Z"}, id="dotted-type"),
    pytest.param({"category": "infra", "type": "disk_warning", "source": "monitor",
                  "payload": {"path": "/", "usage_pct": 91.5}, "timestamp": None, "correlation_id": None},
                 id="explicit-nulls"),
    pytest.param({"category": "security", "type": "lockdown", "source": "guardian",
                  "payload": {"reason": "test", "scope": "all"}}, id="consumer-fails"),
]


@pytest.mark.parametrize("body", VALID_REQUESTS)
def test_valid_requests_validate_and_the_router_answers_per_contract(router, body):
    main, client, delivered = router
    assert_valid(None, body)

    resp = client.post("/events/sync", json=body, headers=AUTH)
    assert resp.status_code == 200, resp.text
    result = resp.json()
    assert_valid("emit_result", result)
    assert_valid("emit_response", result)
    # The result carries exactly the fields the contract names (byte-compatibility pin).
    assert set(result) == set(SCHEMA["$defs"]["emit_result"]["properties"])
    if body.get("correlation_id"):
        assert result["correlation_id"] == body["correlation_id"]

    # What a consumer receives for this event.
    assert delivered, "the catch-all rule must have dispatched the event"
    for event in delivered:
        assert_valid("delivered_event", event)
        assert event["event_id"] == result["event_id"]
        assert event["payload"] == body.get("payload", {})
        assert event["source"] == body["source"]

    resp = client.post("/events", json=body, headers=AUTH)
    assert resp.status_code == 202
    assert_valid("emit_response", resp.json())


def test_rejected_category_response_follows_the_contract(router):
    _, client, _ = router
    body = {"category": "not_in_taxonomy", "type": "x", "source": "test"}
    assert_valid(None, body)  # the taxonomy, not the contract, refuses it
    resp = client.post("/events/sync", json=body, headers=AUTH)
    assert resp.status_code == 422
    assert_valid("emit_rejected", resp.json())
    assert_valid("emit_response", resp.json())
    resp = client.post("/events", json=body, headers=AUTH)
    assert resp.status_code == 202
    assert_valid("emit_response", resp.json())


def _post_all(client) -> list[dict[str, Any]]:
    results = []
    for param in VALID_REQUESTS:
        resp = client.post("/events/sync", json=param.values[0], headers=AUTH)
        assert resp.status_code == 200
        results.append(resp.json())
    return results


def _assert_row_semantics(row: dict[str, Any]) -> None:
    """What JSON Schema leaves as annotations (contentSchema), checked explicitly."""
    for column in ("matched_rules", "consumers_targeted", "delivery_status"):
        decoded = json.loads(row[column])
        assert isinstance(decoded, list) and all(isinstance(x, str) for x in decoded), column
    if row["payload_json"] is not None:
        assert isinstance(json.loads(row["payload_json"]), dict)


def test_pull_with_after_id_follows_the_contract(router):
    _, client, _ = router
    posted = _post_all(client)

    resp = client.get("/events", params={"after_id": 0, "limit": 1000}, headers=AUTH)
    assert resp.status_code == 200
    page = resp.json()
    assert_valid("pull_response", page)
    assert page["count"] == len(page["events"]) == len(posted)
    ids = [row["id"] for row in page["events"]]
    assert ids == sorted(ids), "with after_id rows come oldest first"
    assert [row["event_id"] for row in page["events"]] == [r["event_id"] for r in posted]
    row_props = set(SCHEMA["$defs"]["routing_log_row"]["properties"])
    for row in page["events"]:
        assert set(row) == row_props, "routing-log rows carry exactly the contract's columns"
        _assert_row_semantics(row)

    # The cursor: rows strictly after the given id.
    resp = client.get("/events", params={"after_id": ids[1], "limit": 2}, headers=AUTH)
    tail = resp.json()
    assert_valid("pull_response", tail)
    assert [row["id"] for row in tail["events"]] == ids[2:4]


def test_pull_without_cursor_and_single_row_follow_the_contract(router):
    _, client, _ = router
    posted = _post_all(client)

    page = client.get("/events", headers=AUTH).json()
    assert_valid("pull_response", page)
    assert page["count"] == len(posted)

    for result in posted:
        resp = client.get(f"/events/{result['event_id']}", headers=AUTH)
        assert resp.status_code == 200
        row = resp.json()
        assert_valid("routing_log_row", row)
        _assert_row_semantics(row)
        assert row["correlation_id"] == result["correlation_id"]


# --- Negative cases: requests ---

_BASE = {"category": "session", "type": "start", "source": "hook", "payload": {}}


def _without(key: str) -> dict[str, Any]:
    body = dict(_BASE)
    del body[key]
    return body


# (body, router_also_refuses). Where the router is more lenient than the contract it is
# left that way for compatibility; the contract is what producers must send.
INVALID_REQUESTS = [
    pytest.param(_without("category"), True, id="missing-category"),
    pytest.param(_without("type"), True, id="missing-type"),
    pytest.param(_without("source"), True, id="missing-source"),
    pytest.param(_BASE | {"category": "session.start"}, True, id="dotted-category"),
    pytest.param(_BASE | {"category": ""}, True, id="empty-category"),
    pytest.param(_BASE | {"category": 7}, True, id="non-string-category"),
    pytest.param(_BASE | {"payload": ["a", "b"]}, True, id="payload-array"),
    pytest.param(_BASE | {"payload": None}, True, id="payload-null"),
    pytest.param(_BASE | {"payload": "text"}, True, id="payload-string"),
    pytest.param(_BASE | {"type": ""}, False, id="empty-type"),
    pytest.param(_BASE | {"source": ""}, False, id="empty-source"),
    pytest.param(_BASE | {"severity": "high"}, False, id="unknown-top-level-field"),
    pytest.param(_BASE | {"timestamp": "yesterday"}, False, id="timestamp-not-a-date"),
    pytest.param(_BASE | {"timestamp": "2026-12-11T09:30:00"}, False, id="timestamp-without-offset"),
    pytest.param(_BASE | {"timestamp": "2026-12-11T09:30:00Z\n"}, False, id="timestamp-trailing-newline"),
    pytest.param(_BASE | {"correlation_id": ""}, False, id="empty-correlation-id"),
    # A complete, valid audit payload: only the category is wrong.
    pytest.param(_BASE | {"category": "agent", "type": "dispatch", "payload": {
        "audit_schema": "audit-event.v1", "audit_type": "agent.dispatch",
        "audit_event": {"event_type": "agent.dispatch", "trace_id": "t", "parent_id": "s:n",
                        "timestamp": "2026-12-11T08:00:00Z"}}}, False,
                 id="audit-payload-on-wrong-category"),
]


@pytest.mark.parametrize("body,router_refuses", INVALID_REQUESTS)
def test_invalid_requests_are_refused_by_the_contract(router, body, router_refuses):
    _, client, _ = router
    assert errors(None, body), f"events/v1 must refuse {body}"
    resp = client.post("/events/sync", json=body, headers=AUTH)
    if router_refuses:
        assert resp.status_code == 422
    else:
        # Unchanged router behaviour: it routes what the contract refuses. Pinned here so
        # tightening the router is a deliberate, visible change.
        assert resp.status_code == 200, resp.text


# --- Negative cases: responses ---

def _real_page(client) -> dict[str, Any]:
    _post_all(client)
    page = client.get("/events", params={"after_id": 0}, headers=AUTH).json()
    assert_valid("pull_response", page)
    return page


def _set_row(field: str, value: Any):
    def mutate(page):
        page["events"][0][field] = value
    return mutate


def _drop_row(field: str):
    def mutate(page):
        del page["events"][0][field]
    return mutate


def _drop(field: str):
    def mutate(page):
        del page[field]
    return mutate


def _set(field: str, value: Any):
    def mutate(page):
        page[field] = value
    return mutate


INVALID_PAGES = [
    pytest.param(_drop("events"), id="no-events"),
    pytest.param(_drop("count"), id="no-count"),
    pytest.param(_set("events", {"0": {}}), id="events-not-a-list"),
    pytest.param(_set("count", -1), id="negative-count"),
    pytest.param(_set_row("id", "1"), id="id-as-string"),
    pytest.param(_set_row("id", 0), id="id-zero"),
    pytest.param(_set_row("id", True), id="id-boolean"),
    pytest.param(_set_row("id", 2**63), id="id-beyond-int64"),
    pytest.param(_drop_row("event_id"), id="row-without-event-id"),
    pytest.param(_set_row("event_id", ""), id="empty-event-id"),
    pytest.param(_set_row("matched_rules", ["catch-all"]), id="list-column-as-array"),
    pytest.param(_set_row("payload_json", {"a": 1}), id="payload-as-object"),
    pytest.param(_set_row("timestamp", "2026-12-11 09:30"), id="timestamp-not-rfc3339"),
    pytest.param(_set_row("routing_latency_ms", -1), id="negative-latency"),
    pytest.param(_drop_row("delivery_status"), id="row-without-delivery-status"),
]


@pytest.mark.parametrize("mutate", INVALID_PAGES)
def test_invalid_pull_responses_are_refused(router, mutate):
    _, client, _ = router
    page = _real_page(client)
    mutate(page)
    assert errors("pull_response", page), "events/v1 must refuse this pull response"


@pytest.mark.parametrize("bad", [
    pytest.param({"status": "pending"}, id="unknown-status"),
    pytest.param({"event_id": "x", "status": "rejected"}, id="rejected-without-reason"),
    pytest.param({"event_id": "00000000-0000-4000-8000-000000000000", "correlation_id": "c",
                  "status": "routed", "matched_rules": [], "consumers_targeted": 0,
                  "successes": 0, "failures": 0}, id="result-without-latency"),
    pytest.param({"event_id": "not-a-uuid", "correlation_id": "c", "status": "routed",
                  "matched_rules": [], "consumers_targeted": 0, "successes": 0, "failures": 0,
                  "latency_ms": 1.0}, id="result-event-id-not-uuid"),
])
def test_invalid_emit_responses_are_refused(bad):
    assert errors("emit_response", bad)


def test_delivered_event_with_extra_or_missing_fields_is_refused(router):
    _, client, delivered = router
    client.post("/events/sync", json=VALID_REQUESTS[0].values[0], headers=AUTH)
    event = delivered[0]
    assert errors("delivered_event", event | {"extra": 1})
    assert errors("delivered_event", {k: v for k, v in event.items() if k != "event_id"})


# --- Kernel audit-event v1 folded into events/v1 ---

RFC3339 = SCHEMA["$defs"]["envelope"]["properties"]["timestamp"]["anyOf"][0]


def _is_rfc3339(value: str) -> bool:
    return not list(Draft202012Validator(RFC3339).iter_errors(value))


def audit_event_to_events_v1(audit: dict[str, Any]) -> dict[str, Any]:
    """The mapping documented in contracts/README.md."""
    envelope = {
        "category": "governance",
        "type": "audit_event",
        "source": audit["parent_id"],
        "payload": {
            "audit_schema": "audit-event.v1",
            "audit_type": audit["event_type"],
            "audit_event": copy.deepcopy(audit),
        },
    }
    # The kernel declares timestamp format "date-time" without asserting it, so any string
    # is a valid kernel timestamp. Only an RFC 3339 instant is lifted; any other value
    # travels only inside payload.audit_event (the router stamps its receive time).
    if _is_rfc3339(audit["timestamp"]):
        envelope["timestamp"] = audit["timestamp"]
    if audit["trace_id"]:
        envelope["correlation_id"] = audit["trace_id"]
    return envelope


def audit_event_from_payload(payload: dict[str, Any]) -> dict[str, Any]:
    """The inverse: works on the envelope payload and on a routing-log row's payload_json."""
    assert payload["audit_schema"] == "audit-event.v1"
    return payload["audit_event"]


SHA = "a" * 64
KERNEL_AUDIT_EVENTS = [
    pytest.param({
        "event_type": "stream.event_handled",
        "trace_id": "trace-123",
        "parent_id": "stream_a:node_1",
        "timestamp": "2026-12-11T08:00:00Z",
    }, id="required-only"),
    pytest.param({
        "event_type": "agent.dispatch",
        "trace_id": "trace-456",
        "parent_id": "build-stream:dispatch-node",
        "timestamp": "2026-12-11T08:00:01.250+00:00",
        "model_version": "model-x",
        "system_prompt_hash": SHA,
        "prompt_ref": {"sha256": SHA, "storage_uri": "s3://bucket/prompts/1"},
        "response": "done",
        "tool_calls": [{"tool_name": "read", "input_summary": "a.py", "output_summary": None,
                        "latency_ms": 12.5, "vendor_extra": {"k": [1, 2]}}],
        "cot": None,
        "confidence": 0.82,
        "untrusted_regions": [{"start": 0, "end": 10}],
        "budget_echo": {"max_tokens": 1000},
        "tokens_used": {"input": 120, "output": 45},
        "cost_usd": 0.0031,
    }, id="every-field"),
    pytest.param({
        "event_type": "tool.call",
        "trace_id": "",
        "parent_id": "s:n",
        "timestamp": "2026-12-11T08:00:02+01:00",
        "prompt": "literal ünïcode prompt",
        "response_ref": None,
    }, id="empty-trace-id-and-unicode"),
    # Kernel-valid timestamps that are not RFC 3339 instants (the kernel does not assert
    # format "date-time", and its emitter passes a caller's timestamp through).
    pytest.param({"event_type": "tool.call", "trace_id": "t-naive", "parent_id": "s:n",
                  "timestamp": "2026-12-11T08:00:00"}, id="timestamp-without-offset"),
    pytest.param({"event_type": "tool.call", "trace_id": "t-date", "parent_id": "s:n",
                  "timestamp": "2026-12-11"}, id="timestamp-date-only"),
    pytest.param({"event_type": "tool.call", "trace_id": "t-empty", "parent_id": "s:n",
                  "timestamp": ""}, id="timestamp-empty"),
    pytest.param({"event_type": "tool.call", "trace_id": "t-newline", "parent_id": "s:n",
                  "timestamp": "2026-12-11T08:00:00Z\n"}, id="timestamp-trailing-newline"),
]


@pytest.mark.parametrize("audit", KERNEL_AUDIT_EVENTS)
def test_kernel_audit_event_maps_into_events_v1_losslessly(router, audit):
    _, client, delivered = router
    original = copy.deepcopy(audit)
    kernel_errors = [e.message for e in validator(schema_uri=KERNEL_AUDIT_EVENT_V1_ID).iter_errors(audit)]
    assert not kernel_errors, f"sample is not a valid kernel audit-event v1: {kernel_errors}"

    envelope = audit_event_to_events_v1(audit)
    assert_valid(None, envelope)
    assert envelope["payload"]["audit_type"] == audit["event_type"]
    assert envelope["source"] == audit["parent_id"]
    if _is_rfc3339(audit["timestamp"]):
        assert envelope["timestamp"] == audit["timestamp"]
    else:
        assert "timestamp" not in envelope
    assert envelope.get("correlation_id") == (audit["trace_id"] or None)
    assert audit_event_from_payload(envelope["payload"]) == original

    # Through the router: what a push consumer receives and what a pull consumer reads.
    resp = client.post("/events/sync", json=envelope, headers=AUTH)
    assert resp.status_code == 200, resp.text
    result = resp.json()
    assert result["status"] == "routed"
    if audit["trace_id"]:
        assert result["correlation_id"] == audit["trace_id"]
    assert audit_event_from_payload(delivered[0]["payload"]) == original

    row = client.get(f"/events/{result['event_id']}", headers=AUTH).json()
    assert_valid("routing_log_row", row)
    assert (row["category"], row["type"]) == ("governance", "audit_event")
    assert audit_event_from_payload(json.loads(row["payload_json"])) == original


@pytest.mark.parametrize("change", [
    pytest.param(lambda a: a.pop("trace_id"), id="missing-trace-id"),
    pytest.param(lambda a: a.update(parent_id="no-colon"), id="parent-id-pattern"),
    pytest.param(lambda a: a.update(prompt="p", prompt_ref={"sha256": SHA, "storage_uri": "s3://b/k"}),
                 id="prompt-and-prompt-ref"),
    pytest.param(lambda a: a.update(confidence=1.5), id="confidence-above-1"),
    pytest.param(lambda a: a.update(unknown_field=1), id="unknown-audit-field"),
    pytest.param(lambda a: a.update(tokens_used={"input": -1}), id="negative-tokens"),
])
def test_invalid_kernel_audit_event_is_refused_inside_events_v1(change):
    audit = copy.deepcopy(KERNEL_AUDIT_EVENTS[0].values[0])
    envelope = audit_event_to_events_v1(audit)
    change(envelope["payload"]["audit_event"])
    assert errors(None, envelope), "events/v1 must refuse an invalid kernel audit-event inside the envelope"


@pytest.mark.parametrize("change", [
    pytest.param(lambda e: e.update(category="agent"), id="wrong-category"),
    pytest.param(lambda e: e.update(type="violation"), id="wrong-type"),
    pytest.param(lambda e: e["payload"].pop("audit_event"), id="no-audit-event"),
    pytest.param(lambda e: e["payload"].pop("audit_type"), id="no-audit-type"),
])
def test_audit_envelope_shape_is_enforced(change):
    envelope = audit_event_to_events_v1(copy.deepcopy(KERNEL_AUDIT_EVENTS[0].values[0]))
    change(envelope)
    assert errors(None, envelope)
