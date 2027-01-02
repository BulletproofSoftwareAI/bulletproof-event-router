"""Dispatch contract: what the router does with consumer fields it does not implement.

Regression tests for the 2026-11-04 release audit:
- an unknown direct action used to return success unlogged, so the example config's
  security / governance alerts (`notify_operator`) were recorded `ok` and reached nobody;
- a conductor consumer's `action:` (e.g. `increment_counter`) was ignored and the whole
  event object overwrote the counter field;
- an exhausted DLQ entry could never be replayed by hand, although bulk replay selects it;
- the shipped example config declared actions, keys and a `wildcard_routes:` block that
  the router never implements or reads.
"""

import asyncio
import json
import logging
import sys
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path

import pytest
import yaml

REPO = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO))
EXAMPLE_RULES = REPO / "config.example" / "routing-rules.yaml"


@pytest.fixture()
def app_main(tmp_path, monkeypatch):
    """Import app.main with an isolated SQLite db and no config files."""
    monkeypatch.setenv("DLQ_PATH", str(tmp_path / "test-dlq.sqlite"))
    monkeypatch.setenv("EVENTS_DIR", str(tmp_path))
    for mod in list(sys.modules):
        if mod.startswith("app"):
            del sys.modules[mod]
    from app import main
    main.db_init()
    return main


def _event() -> dict:
    return {
        "event_id": "evt-1",
        "category": "security",
        "type": "lockdown",
        "payload": {"reason": "test"},
        "source": "test",
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "correlation_id": "corr-1",
    }


def test_unknown_direct_action_is_a_logged_failure(app_main, caplog):
    caplog.set_level(logging.WARNING, logger=app_main.log.name)
    ok, reason = asyncio.run(app_main._dispatch_direct({"type": "direct", "action": "notify_operator"}, _event()))
    assert ok is False
    assert "notify_operator" in reason
    assert any("notify_operator" in r.getMessage() for r in caplog.records if r.levelno >= logging.WARNING)


def test_unknown_direct_action_is_not_recorded_as_routed(app_main):
    app_main._state["taxonomy"] = {"categories": {"security": {}}}
    app_main._state["routes"] = {"routes": [
        {"event": "security.lockdown", "handlers": [{"type": "direct", "action": "notify_operator"}]},
    ]}
    ev = app_main.IncomingEvent(category="security", type="lockdown", payload={}, source="test")
    result = asyncio.run(app_main.route_event(ev))
    assert result["status"] == "all_failed"
    assert result["successes"] == 0 and result["failures"] == 1
    with closing(app_main.db_connect()) as conn:
        statuses = json.loads(conn.execute("SELECT delivery_status FROM routing_log").fetchone()[0])
        dlq = conn.execute("SELECT COUNT(*) FROM dlq").fetchone()[0]
    assert statuses and statuses[0].startswith("fail:")
    assert dlq == 1  # visible in GET /dlq, not dropped


def test_implemented_direct_actions_still_succeed(app_main):
    assert asyncio.run(app_main._dispatch_direct({"action": "log_event"}, _event()))[0] is True
    assert asyncio.run(app_main._dispatch_direct({"action": "broadcast_ws"}, _event()))[0] is True


def test_conductor_unsupported_action_does_not_overwrite_the_field(app_main, tmp_path):
    state = tmp_path / "conductor-state.json"
    state.write_text(json.dumps({"event_routing": {"events_emitted": 7}}))
    consumer = {"type": "conductor", "action": "increment_counter",
                "field": "event_routing.events_emitted", "target_directory": str(tmp_path)}
    ok, reason = asyncio.run(app_main._dispatch_state_update(consumer, _event()))
    assert ok is False
    assert "increment_counter" in reason
    assert json.loads(state.read_text())["event_routing"]["events_emitted"] == 7


def test_conductor_without_action_assigns_the_event(app_main, tmp_path):
    state = tmp_path / "conductor-state.json"
    state.write_text(json.dumps({}))
    consumer = {"type": "conductor", "field": "event_routing.last_event", "target_directory": str(tmp_path)}
    ok, _ = asyncio.run(app_main._dispatch_state_update(consumer, _event()))
    assert ok is True
    assert json.loads(state.read_text())["event_routing"]["last_event"]["type"] == "lockdown"


def test_exhausted_dlq_entry_can_be_replayed_by_hand(app_main):
    app_main.dlq_add("evt-x", _event(), json.dumps({"type": "direct", "action": "log_event"}), "down")
    with closing(app_main.db_connect()) as conn:
        conn.execute("UPDATE dlq SET status = 'exhausted', retry_count = ? WHERE event_id = 'evt-x'",
                     (app_main.DLQ_MAX_RETRIES,))
        conn.commit()
    ok, reason = asyncio.run(app_main.dlq_replay("evt-x"))
    assert ok is True, reason
    with closing(app_main.db_connect()) as conn:
        assert conn.execute("SELECT status FROM dlq WHERE event_id = 'evt-x'").fetchone()[0] == "replayed"


def test_retry_worker_still_skips_exhausted_entries(app_main):
    """The automatic worker owns the retry budget; only a manual replay goes past it."""
    import inspect
    src = inspect.getsource(app_main._dlq_retry_worker)
    assert "status IN ('pending','retrying') AND retry_count < ?" in src


# --- the shipped example config must only use what the router implements ---

IMPLEMENTED_DIRECT = {"log_event", "broadcast_ws"}


def _example_handlers():
    data = yaml.safe_load(EXAMPLE_RULES.read_text())
    for rule in data.get("routes", []):
        for h in rule.get("handlers") or rule.get("consumers") or []:
            yield rule.get("event") or rule.get("name"), h


def test_example_config_has_no_unread_rule_blocks():
    data = yaml.safe_load(EXAMPLE_RULES.read_text())
    assert "wildcard_routes" not in data, "match_rules reads only routes:/rules:"


def test_example_config_direct_actions_are_implemented():
    bad = [(ev, h.get("action")) for ev, h in _example_handlers()
           if h.get("type") in ("direct", "direct_action") and h.get("action", "log_event") not in IMPLEMENTED_DIRECT]
    assert bad == []


def test_example_config_conductor_handlers_have_no_action():
    bad = [(ev, h.get("action")) for ev, h in _example_handlers()
           if h.get("type") in ("conductor", "conductor_state_update") and h.get("action") not in (None, "set")]
    assert bad == []


def test_example_config_declares_no_unimplemented_handler_keys():
    unread = {"message", "priority", "level", "auth_method", "auth_secret_env"}
    bad = [(ev, sorted(unread & set(h))) for ev, h in _example_handlers() if unread & set(h)]
    assert bad == []


def test_example_wildcard_rule_matches(app_main):
    app_main._state["routes"] = yaml.safe_load(EXAMPLE_RULES.read_text())
    names = [r.get("event") for r in app_main.match_rules("schedule", "daily", {})]
    assert "schedule.*" in names
