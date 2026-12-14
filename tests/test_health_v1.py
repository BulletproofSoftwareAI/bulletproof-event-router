"""health/v1 conformance (bulletproof-marketplace contracts/health-v1.md).

The contract's conformance list: the shape; 503 only when a required check is down; every
optional dependency `off` when unconfigured and `degraded` (never `down`) when it fails; no
URL or secret in any `detail`; public, uncached, the same answer for every caller.
"""
from __future__ import annotations

import asyncio
import re
import sqlite3
import sys
from pathlib import Path

import httpx
import pytest
import yaml

REPO = Path(__file__).resolve().parent.parent
EXAMPLE_TAXONOMY = REPO / "config.example" / "taxonomy.yaml"
TOKEN = "EXAMPLE-health-token"
SEMVER = re.compile(r"^\d+\.\d+\.\d+(?:[-+][0-9A-Za-z.-]+)?$")
SNAKE = re.compile(r"^[a-z][a-z0-9_]*$")
# A detail carries counts, versions and error class names only.
LEAKS = re.compile(r"://|(?:^|\s)/[A-Za-z]|\\|@|token|secret|password|EXAMPLE-", re.I)


def assert_health_v1(body: dict, code: int, name: str) -> None:
    assert body["contract"] == "health/v1"
    assert body["name"] == name
    assert SEMVER.match(body["version"]), body["version"]
    assert body["status"] in ("ok", "degraded", "down")
    assert isinstance(body["checks"], list) and body["checks"]
    seen = set()
    for c in body["checks"]:
        assert set(c) == {"name", "status", "detail"}, c
        assert SNAKE.match(c["name"]) and c["name"] not in seen, c
        seen.add(c["name"])
        assert c["status"] in ("ok", "degraded", "down", "off"), c
        assert isinstance(c["detail"], str) and c["detail"] and not LEAKS.search(c["detail"]), c
    ranks = {"ok": 0, "degraded": 1, "down": 2}
    worst = max((ranks[c["status"]] for c in body["checks"] if c["status"] != "off"), default=0)
    assert ranks[body["status"]] == worst
    assert code == (503 if body["status"] == "down" else 200)


@pytest.fixture()
def router(tmp_path, monkeypatch):
    monkeypatch.setenv("DLQ_PATH", str(tmp_path / "health.sqlite"))
    monkeypatch.setenv("EVENTS_DIR", str(tmp_path))
    monkeypatch.setenv("EVENT_ROUTER_TOKEN", TOKEN)
    for mod in list(sys.modules):
        if mod == "app" or mod.startswith("app."):
            del sys.modules[mod]
    from app import main

    main.db_init()
    loop = asyncio.new_event_loop()
    client = httpx.AsyncClient(transport=httpx.ASGITransport(app=main.app), base_url="http://router")

    def get(headers=None):
        r = loop.run_until_complete(client.get("/health", headers=headers or {}))
        return r, r.json()

    yield main, get
    loop.run_until_complete(client.aclose())
    loop.close()


def by_name(body):
    return {c["name"]: c for c in body["checks"]}


def test_installed_alone_is_ok_with_optional_checks_off(router):
    main, get = router
    r, body = get()
    assert_health_v1(body, r.status_code, "event-router")
    assert body["status"] == "ok"
    checks = by_name(body)
    assert checks["store"]["status"] == "ok"
    assert checks["taxonomy"]["status"] == "off"
    assert checks["routes"]["status"] == "off"
    assert checks["deliveries"]["status"] == "ok"
    assert r.headers["cache-control"] == "no-store"
    assert r.headers["content-type"].startswith("application/json")


def test_configured_router_is_ok(router):
    main, get = router
    main._state["taxonomy"] = yaml.safe_load(EXAMPLE_TAXONOMY.read_text(encoding="utf-8"))
    main._state["routes"] = {"routes": [{"name": "all", "event": "*", "handlers": []}]}
    r, body = get()
    assert_health_v1(body, r.status_code, "event-router")
    checks = by_name(body)
    assert checks["taxonomy"]["status"] == "ok" and checks["routes"]["detail"] == "1 rules"
    assert body["version"] == main.__version__


def test_pending_deliveries_degrade_never_down(router):
    main, get = router
    from contextlib import closing
    with closing(main.db_connect()) as conn:
        cols = [r[1] for r in conn.execute("PRAGMA table_info(dlq)")]
        values = {c: "x" for c in cols if c != "id"}
        values["status"] = "pending"
        conn.execute(f"INSERT INTO dlq ({','.join(values)}) VALUES ({','.join('?' * len(values))})",
                     list(values.values()))
        conn.commit()
    r, body = get()
    assert_health_v1(body, r.status_code, "event-router")
    assert body["status"] == "degraded" and r.status_code == 200
    assert by_name(body)["deliveries"] == {"name": "deliveries", "status": "degraded",
                                           "detail": "1 deliveries pending retry"}
    assert body["dlq_pending"] == 1  # the older field is kept


def test_unreadable_store_is_down_and_503(router, monkeypatch):
    main, get = router

    def broken():
        raise sqlite3.OperationalError("unable to open database file /secret/path")

    monkeypatch.setattr(main, "_dlq_pending_count_strict", broken)
    r, body = get()
    assert_health_v1(body, r.status_code, "event-router")
    assert r.status_code == 503 and body["status"] == "down"
    assert by_name(body)["store"]["detail"] == "OperationalError"  # class name only, no path


def test_public_and_the_same_for_every_caller(router):
    main, get = router
    r1, b1 = get()
    r2, b2 = get({"Authorization": f"Bearer {TOKEN}"})
    assert r1.status_code == r2.status_code == 200
    b1.pop("uptime_seconds"), b2.pop("uptime_seconds")
    assert b1 == b2


def test_older_fields_are_kept(router):
    _, get = router
    _, body = get()
    for key in ("uptime_seconds", "taxonomy_loaded", "routes_loaded", "registry_loaded",
                "events_received_total", "dlq_pending"):
        assert key in body


def test_conformance_helper_rejects_a_leaky_detail():
    body = {"contract": "health/v1", "name": "event-router", "version": "1.0.0", "status": "ok",
            "checks": [{"name": "store", "status": "ok", "detail": "http://10.0.0.1:5432"}]}
    with pytest.raises(AssertionError):
        assert_health_v1(body, 200, "event-router")
