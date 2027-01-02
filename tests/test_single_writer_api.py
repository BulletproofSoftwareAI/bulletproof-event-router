"""End-to-end: a real router process, ingest traffic, and POST /admin/prune at the same time.

This is the regression test for the exit-135 / WAL-corruption incident: pruning used to
be done by a second process opening the router's database. Now the only process that
opens the file is the router itself; the prune is requested over HTTP while ingest
writers keep posting, and afterwards the database must pass PRAGMA integrity_check with
no event lost. It also covers the HTTP surface the runtime scripts use instead of the
file: GET /events?after_id=... and the /admin/* token separation.
"""

from __future__ import annotations

import json
import os
import shutil
import socket
import sqlite3
import subprocess
import sys
import threading
import time
from contextlib import closing
from datetime import datetime, timedelta, timezone
from pathlib import Path

import httpx
import pytest

REPO = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO))

INGEST = "EXAMPLE-ingest-token"
ADMIN = "EXAMPLE-admin-token"
OLD_ROWS = 40000
RECENT_ROWS = 500
WRITERS = 4
EVENTS_PER_WRITER = 150


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def _seed(db: Path) -> None:
    """Create the schema and old/recent rows BEFORE the router starts (no concurrent opener)."""
    from app.main import DLQ_SCHEMA  # schema only; this import opens no database
    now = datetime.now(timezone.utc)
    old_ts = (now - timedelta(days=60)).isoformat()
    new_ts = (now - timedelta(minutes=1)).isoformat()
    with closing(sqlite3.connect(db)) as conn:
        conn.execute("PRAGMA journal_mode=WAL")
        conn.executescript(DLQ_SCHEMA)
        rows = [(f"old-{i}", old_ts, json.dumps({"pad": "o" * 300})) for i in range(OLD_ROWS)]
        rows += [(f"recent-{i}", new_ts, json.dumps({"pad": "r" * 300})) for i in range(RECENT_ROWS)]
        conn.executemany(
            "INSERT INTO routing_log (event_id, correlation_id, category, type, matched_rules, "
            "consumers_targeted, delivery_status, routing_latency_ms, timestamp, payload_json) "
            "VALUES (?, 'seed', 'session', 'start', '[]', '[]', '[]', 1.0, ?, ?)",
            rows,
        )
        conn.commit()


@pytest.fixture(scope="module")
def router(tmp_path_factory):
    tmp = tmp_path_factory.mktemp("router")
    db = tmp / "router.sqlite"
    shutil.copy(REPO / "config.example" / "taxonomy.yaml", tmp)
    _seed(db)
    port = _free_port()
    env = {k: v for k, v in os.environ.items() if not k.startswith(("EVENT_", "PRUNE_", "DLQ_"))}
    env.update({
        "DLQ_PATH": str(db),
        "EVENTS_DIR": str(tmp),          # only the example taxonomy: no routes, default policy
        "EVENT_ROUTER_TOKEN": INGEST,
        "EVENT_ROUTER_ADMIN_TOKEN": ADMIN,
        "EVENT_ARCHIVE_DIR": str(tmp / "archives"),
        "PRUNE_INTERVAL_SECONDS": "0",   # only the explicit API call prunes in this test
        "PRUNE_BATCH_ROWS": "500",       # many short write transactions to interleave with ingest
        "PYTHONDONTWRITEBYTECODE": "1",
    })
    log = open(tmp / "uvicorn.log", "w")  # noqa: SIM115
    proc = subprocess.Popen(
        [sys.executable, "-m", "uvicorn", "app.main:app", "--host", "127.0.0.1", "--port", str(port),
         "--log-level", "warning"],
        cwd=REPO, env=env, stdout=log, stderr=subprocess.STDOUT,
    )
    base = f"http://127.0.0.1:{port}"
    deadline = time.monotonic() + 20
    while time.monotonic() < deadline:
        try:
            if httpx.get(f"{base}/health", timeout=1).status_code == 200:
                break
        except httpx.HTTPError:
            pass
        if proc.poll() is not None:
            break
        time.sleep(0.1)
    else:
        proc.kill()
        pytest.fail("router did not become healthy")
    if proc.poll() is not None:
        pytest.fail(f"router exited early: {(tmp / 'uvicorn.log').read_text()[-2000:]}")
    yield {"base": base, "db": db, "tmp": tmp, "proc": proc}
    if proc.poll() is None:
        proc.terminate()
        proc.wait(timeout=15)
    log.close()


def _auth(token: str) -> dict:
    return {"Authorization": f"Bearer {token}"}


def test_admin_requires_the_admin_token(router):
    base = router["base"]
    assert httpx.post(f"{base}/admin/prune?dry_run=true", timeout=10).status_code == 401
    # The ingest token opens ingest, not /admin/* while an admin token is configured.
    assert httpx.post(f"{base}/admin/prune?dry_run=true", headers=_auth(INGEST), timeout=10).status_code == 401
    r = httpx.post(f"{base}/admin/prune?dry_run=true", headers=_auth(ADMIN), timeout=30)
    assert r.status_code == 200
    assert r.json()["dry_run"] is True
    assert r.json()["deleted"]["routing_log"] == OLD_ROWS


def test_events_after_id_is_an_ascending_cursor(router):
    base = router["base"]
    r = httpx.get(f"{base}/events", params={"after_id": OLD_ROWS - 3, "limit": 5},
                  headers=_auth(INGEST), timeout=10)
    assert r.status_code == 200
    ids = [e["id"] for e in r.json()["events"]]
    assert ids == list(range(OLD_ROWS - 2, OLD_ROWS + 3))
    assert httpx.get(f"{base}/events", params={"after_id": 0}, timeout=10).status_code == 401


def test_async_ingest_requires_the_ingest_token(router):
    # POST /events is the fire-and-forget ingest route every hook uses. It must refuse a
    # missing or wrong token (401) and accept the ingest token (202, the positive control).
    base = router["base"]
    event = {"category": "session", "type": "start", "source": "auth-test",
             "payload": {"marker": "async-ingest-auth"}}
    assert httpx.post(f"{base}/events", json=event, timeout=10).status_code == 401
    assert httpx.post(f"{base}/events", json=event, headers=_auth("EXAMPLE-wrong-token"),
                      timeout=10).status_code == 401
    assert httpx.post(f"{base}/events", json=event, headers={"X-Router-Token": "EXAMPLE-wrong-token"},
                      timeout=10).status_code == 401
    assert httpx.post(f"{base}/events", json=event, headers=_auth(INGEST), timeout=10).status_code == 202


def test_prune_during_ingest_keeps_database_intact(router):
    base, db = router["base"], router["db"]
    results: list[tuple[float, int]] = []
    errors: list[str] = []
    lock = threading.Lock()
    started = threading.Barrier(WRITERS + 1)

    def writer(idx: int) -> None:
        with httpx.Client(base_url=base, headers=_auth(INGEST), timeout=60) as client:
            started.wait()
            for n in range(EVENTS_PER_WRITER):
                try:
                    r = client.post("/events/sync", json={
                        "category": "session", "type": "start", "source": "concurrency-test",
                        "payload": {"marker": "concurrency-marker", "writer": idx, "n": n},
                    })
                    with lock:
                        results.append((time.monotonic(), r.status_code))
                except httpx.HTTPError as exc:
                    with lock:
                        errors.append(repr(exc))

    threads = [threading.Thread(target=writer, args=(i,)) for i in range(WRITERS)]
    for t in threads:
        t.start()
    started.wait()
    while len(results) < 20:  # ingest is demonstrably flowing before the prune starts
        time.sleep(0.01)
    t0 = time.monotonic()
    prune = httpx.post(f"{base}/admin/prune", headers=_auth(ADMIN), timeout=300)
    t1 = time.monotonic()
    for t in threads:
        t.join(timeout=300)

    assert errors == []
    assert prune.status_code == 200, prune.text
    body = prune.json()
    assert body["deleted"]["routing_log"] == OLD_ROWS
    assert [s for _, s in results if s != 200] == [], "an ingest write failed during the prune"
    assert len(results) == WRITERS * EVENTS_PER_WRITER
    overlapped = sum(1 for ts, _ in results if t0 <= ts <= t1)
    assert overlapped > 0, "no ingest request completed while the prune ran; the test proved nothing"

    # The router reports the result as its last prune.
    status = httpx.get(f"{base}/admin/prune", headers=_auth(ADMIN), timeout=10).json()
    assert status["last_prune"]["summary"] == body["summary"]

    # Stop the only writer, then inspect the file.
    proc = router["proc"]
    proc.terminate()
    proc.wait(timeout=15)
    with closing(sqlite3.connect(db)) as conn:
        assert conn.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
        assert conn.execute("SELECT count(*) FROM routing_log WHERE event_id LIKE 'old-%'").fetchone()[0] == 0
        assert conn.execute(
            "SELECT count(*) FROM routing_log WHERE event_id LIKE 'recent-%'").fetchone()[0] == RECENT_ROWS
        assert conn.execute(
            "SELECT count(*) FROM routing_log WHERE payload_json LIKE '%concurrency-marker%'"
        ).fetchone()[0] == WRITERS * EVENTS_PER_WRITER
