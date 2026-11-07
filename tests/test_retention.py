"""Unit tests for in-service retention (app/retention.py) and its policy resolution."""

from __future__ import annotations

import gzip
import json
import sys
import threading
from contextlib import closing
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

UTC = timezone.utc


@pytest.fixture()
def app_main(tmp_path, monkeypatch):
    """Import app.main with an isolated SQLite db and archive dir."""
    monkeypatch.setenv("DLQ_PATH", str(tmp_path / "router.sqlite"))
    monkeypatch.setenv("EVENTS_DIR", str(tmp_path))  # no configs — empty defaults
    monkeypatch.setenv("EVENT_ARCHIVE_DIR", str(tmp_path / "archives"))
    for mod in list(sys.modules):
        if mod == "app" or mod.startswith("app."):
            del sys.modules[mod]
    from app import main
    main.db_init()
    return main


def _iso(dt: datetime) -> str:
    return dt.isoformat()


def seed(main, *, old: int, recent: int, old_dlq: int = 0, old_delayed: int = 0) -> None:
    now = datetime.now(UTC)
    old_ts = _iso(now - timedelta(days=60))
    new_ts = _iso(now - timedelta(minutes=5))
    with closing(main.db_connect()) as conn:
        conn.executemany(
            "INSERT INTO routing_log (event_id, correlation_id, category, type, matched_rules, "
            "consumers_targeted, delivery_status, routing_latency_ms, timestamp, payload_json) "
            "VALUES (?, 'c', 'session', 'start', '[]', '[]', '[]', 1.0, ?, ?)",
            [(f"old-{i}", old_ts, json.dumps({"pad": "x" * 200})) for i in range(old)]
            + [(f"new-{i}", new_ts, json.dumps({"pad": "y" * 200})) for i in range(recent)],
        )
        conn.executemany(
            "INSERT INTO dlq (event_id, event_category, event_type, event_payload, target_consumer, "
            "failure_reason, first_failure_timestamp, expiry_timestamp) VALUES (?, 's', 't', '{}', 'x', 'r', ?, ?)",
            [(f"dlq-{i}", old_ts, old_ts) for i in range(old_dlq)],
        )
        conn.executemany(
            "INSERT INTO delayed_dispatch (bucket, due_at, consumer_json, event_json, created_at, updated_at) "
            "VALUES (?, ?, '{}', '{}', ?, ?)",
            [(f"b-{i}", old_ts, old_ts, old_ts) for i in range(old_delayed)],
        )
        conn.execute("INSERT INTO workflow_health (workflow_name, last_status) VALUES ('wf', 'success')")
        conn.commit()


def count(main, sql: str) -> int:
    with closing(main.db_connect()) as conn:
        return conn.execute(sql).fetchone()[0]


class TestPolicy:
    def test_yaml_dead_letter_block_wins(self):
        from app.retention import policy_from_config
        p = policy_from_config({"dead_letter": {"retention_days": 7, "max_db_size_mb": 50}}, "99", "999")
        assert (p.retention_days, p.max_db_size_mb) == (7, 50)
        assert "routing-rules.yaml" in p.source

    def test_global_retention_key_is_honoured(self):
        from app.retention import policy_from_config
        p = policy_from_config({"global": {"dead_letter_retention_days": 14}}, None, None)
        assert p.retention_days == 14 and p.max_db_size_mb == 100

    def test_env_then_default(self):
        from app.retention import policy_from_config
        assert policy_from_config({}, "12", "64").retention_days == 12
        assert policy_from_config({}, "12", "64").max_db_size_mb == 64
        d = policy_from_config(None, None, None)
        assert (d.retention_days, d.max_db_size_mb) == (30, 100)

    def test_garbage_values_fall_back(self):
        from app.retention import policy_from_config
        p = policy_from_config({"dead_letter": {"retention_days": "soon", "max_db_size_mb": -1}}, "x", "0")
        assert (p.retention_days, p.max_db_size_mb) == (30, 100)

    def test_cutoff_uses_T_separator(self):
        from app.retention import cutoff_iso
        c = cutoff_iso(30, datetime(2026, 10, 29, 12, 0, tzinfo=UTC))
        assert c == "2026-09-29T12:00:00"


class TestRunPrune:
    def test_deletes_only_rows_past_retention_and_archives_them(self, app_main, tmp_path):
        seed(app_main, old=1200, recent=300, old_dlq=7, old_delayed=3)
        result = __import__("asyncio").run(app_main.run_prune_now())
        assert result["deleted"] == {"routing_log": 1200, "dlq": 7, "delayed_dispatch": 3}
        assert count(app_main, "SELECT count(*) FROM routing_log") == 300
        assert count(app_main, "SELECT count(*) FROM routing_log WHERE event_id LIKE 'old-%'") == 0
        assert count(app_main, "SELECT count(*) FROM workflow_health") == 1  # never pruned
        archived = 0
        for f in (tmp_path / "archives").glob("routing_log-*.jsonl.gz"):
            with gzip.open(f, "rt") as fh:
                rows = [json.loads(line) for line in fh]
            assert all(r["event_id"].startswith("old-") for r in rows)
            assert all("_prune_rowid" not in r for r in rows)
            archived += len(rows)
        assert archived == 1200
        assert app_main._state["last_prune"]["summary"] == result["summary"]
        with closing(app_main.db_connect()) as conn:
            assert conn.execute("PRAGMA integrity_check").fetchone()[0] == "ok"

    def test_small_batches_delete_everything(self, app_main, monkeypatch):
        seed(app_main, old=1003, recent=10)
        monkeypatch.setattr(app_main, "PRUNE_BATCH_ROWS", 100)
        result = __import__("asyncio").run(app_main.run_prune_now())
        assert result["deleted"]["routing_log"] == 1003
        assert count(app_main, "SELECT count(*) FROM routing_log") == 10

    def test_dry_run_changes_nothing(self, app_main, tmp_path):
        seed(app_main, old=50, recent=5)
        result = __import__("asyncio").run(app_main.run_prune_now(dry_run=True))
        assert result["dry_run"] is True
        assert result["deleted"]["routing_log"] == 50
        assert result["summary"].startswith("DRY-RUN ")
        assert count(app_main, "SELECT count(*) FROM routing_log") == 55
        assert not (tmp_path / "archives").exists()
        assert app_main._state["last_prune"] is None  # dry runs are not recorded as the last prune

    def test_size_cap_trims_oldest_routing_rows(self, app_main, tmp_path):
        from app import retention
        seed(app_main, old=0, recent=6000)  # ~1.5 MB of rows inside the retention window
        policy = retention.PrunePolicy(30, 1, "test")  # 1 MB cap
        result = retention.run_prune(app_main.db_connect, app_main.DLQ_PATH, policy,
                                     archive_dir=tmp_path / "archives", batch_rows=500)
        assert result["deleted"]["routing_log"] == 0
        assert result["size_trimmed"] > 0
        assert result["size_after_bytes"] <= 1024 * 1024
        assert result["over_cap"] is False
        remaining = count(app_main, "SELECT count(*) FROM routing_log")
        assert remaining == 6000 - result["size_trimmed"]

    def test_second_concurrent_prune_is_refused(self, app_main):
        from app import retention
        assert retention._PRUNE_LOCK.acquire(blocking=False)
        try:
            with pytest.raises(retention.PruneBusy):
                retention.run_prune(app_main.db_connect, app_main.DLQ_PATH,
                                    retention.PrunePolicy(30, 100, "t"), archive_dir=None)
        finally:
            retention._PRUNE_LOCK.release()

    def test_archive_files_past_retention_are_removed(self, app_main, tmp_path):
        import os
        import time
        from app import retention
        arch = tmp_path / "archives"
        arch.mkdir()
        stale = arch / "routing_log-20200101.jsonl.gz"
        stale.write_bytes(b"")
        old = time.time() - 100 * 86400
        os.utime(stale, (old, old))
        fresh = arch / "routing_log-20991231.jsonl.gz"
        fresh.write_bytes(b"")
        assert retention.prune_archives(arch, 90, dry_run=False) == 1
        assert not stale.exists() and fresh.exists()


class TestInProcessConcurrency:
    def test_prune_while_writers_insert_keeps_db_intact(self, app_main):
        """Writers on other threads keep logging while a batched prune runs.

        Every connection is a service connection (busy_timeout, same journal mode), so
        no write may fail and the database must pass integrity_check afterwards.
        """
        from app import retention
        seed(app_main, old=20000, recent=0)
        stop = threading.Event()
        errors: list[BaseException] = []
        written = [0] * 4

        def writer(idx: int) -> None:
            n = 0
            try:
                while not stop.is_set() or n < 200:
                    app_main.log_routing_decision(
                        f"w{idx}-{n}", "corr", "session", "start", ["r"], ["c"], ["ok"], 1.0,
                        {"writer": idx, "n": n},
                    )
                    n += 1
                    written[idx] = n
            except BaseException as exc:  # noqa: BLE001
                errors.append(exc)
            written[idx] = n

        threads = [threading.Thread(target=writer, args=(i,)) for i in range(4)]
        for t in threads:
            t.start()
        while sum(written) < 20:  # writers are demonstrably running before the prune starts
            threading.Event().wait(0.01)
        before = sum(written)
        result = retention.run_prune(app_main.db_connect, app_main.DLQ_PATH,
                                     retention.PrunePolicy(30, 100, "test"),
                                     archive_dir=None, batch_rows=250)
        during = sum(written) - before
        stop.set()
        for t in threads:
            t.join(timeout=60)

        assert errors == []
        assert during > 0, "no write overlapped the prune; the test proved nothing"
        assert result["deleted"]["routing_log"] == 20000
        assert count(app_main, "SELECT count(*) FROM routing_log") == sum(written)
        with closing(app_main.db_connect()) as conn:
            assert conn.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
