"""T5 acceptance tests: bridge cost backfill through the metrics-engine HTTP endpoint.

REQ-OBS-002 / REQ-OBS-003 / REQ-OBS-004, contract E-1. Tests BR-01..BR-09, BR-11, BR-12
(BR-10 was withdrawn with OD-4 and its ID is not reused).
"""
from __future__ import annotations

import hashlib
import hmac
import re
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest import mock

import psycopg2

from _load import BRIDGE_PATH, CaptureServer, load_bridge

# Shared HMAC vector (architecture-spec §4, computed once in T2):
# secret "obs-test-vector-secret", ts "1760000000", body {"events":[]}.
VECTOR_SECRET = "obs-test-vector-secret"
VECTOR_TS = "1760000000"
VECTOR_BODY = b'{"events":[]}'
VECTOR_HEX = "b829c3e971973928b56a3c4edcfebaa45c1aa9aeb4cedec5a45facae062838c5"

CASE_SQL = (
    "CASE WHEN cost_microcents > 0 THEN cost_microcents::float8 / 1000000 "
    "ELSE cost_cents::float8 END"
)
UTC = timezone.utc


def _row(i: int, created: datetime, session: str = "sess-1", cents: float = 0.255):
    """One fake cost_events row in the column order of the candidate query."""
    return (i, session, created, cents, 750, 360)


class FakeCursor:
    def __init__(self, conn: "FakeConn") -> None:
        self.conn = conn
        self._result: list = []

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def execute(self, sql: str, params=None) -> None:
        self.conn.executed.append((sql, params))
        if self.conn.raise_exc is not None:
            raise self.conn.raise_exc
        if "min(created_at)" in sql:
            self._result = [(self.conn.min_created,)]
        else:
            start, end, limit = params
            rows = self.conn.rows_for(start, end)
            self._result = rows[:limit]

    def fetchall(self):
        return list(self._result)

    def fetchone(self):
        return self._result[0] if self._result else None


class FakeConn:
    """Stand-in for the agent_economics psycopg2 connection."""

    def __init__(self, rows_for=None, min_created=None, raise_exc=None) -> None:
        self.rows_for = rows_for or (lambda start, end: [])
        self.min_created = min_created
        self.raise_exc = raise_exc
        self.executed: list[tuple[str, object]] = []
        self.closed = 0
        self.close_calls = 0

    def cursor(self):
        return FakeCursor(self)

    def close(self) -> None:
        self.close_calls += 1
        self.closed = 1


class BridgeBackfillBase(unittest.TestCase):
    def setUp(self) -> None:
        self.bd = load_bridge(
            METRICS_BACKFILL_HMAC_SECRET=VECTOR_SECRET,
            METRICS_BACKFILL_ENABLED="1",
            # The backfill is opt-in on ECONOMICS_DSN; the connection itself is a FakeConn.
            ECONOMICS_DSN="host=127.0.0.1 user=test-only dbname=agent_economics",
        )
        self.log_path = Path(self.bd._test_tmpdir) / "test.log"
        patcher = mock.patch.object(self.bd, "LOG_PATH", self.log_path)
        patcher.start()
        self.addCleanup(patcher.stop)
        self.server = CaptureServer().__enter__()
        self.addCleanup(self.server.__exit__, None, None, None)
        self.bd.METRICS_ENGINE_BASE_URL = self.server.base_url

    def use_conn(self, conn: FakeConn) -> FakeConn:
        self.bd._eco_conn_holder["conn"] = conn
        return conn

    def log_text(self) -> str:
        return self.log_path.read_text() if self.log_path.exists() else ""


class TestBR01Signature(BridgeBackfillBase):
    def test_shared_vector(self):
        self.assertEqual(self.bd._sign_metrics_backfill(VECTOR_BODY, VECTOR_TS), VECTOR_HEX)

    def test_post_headers_and_signature(self):
        start = datetime(2026, 10, 7, 17, 0, tzinfo=UTC)
        end = start + timedelta(minutes=32)
        cands = [{"cost_event_id": 1, "session_id": "s", "created_at": (start + timedelta(minutes=5)).isoformat(),
                  "cost_cents": 0.5, "input_tokens": 1, "output_tokens": 2}]
        self.server.reply = {"updated": 1, "updated_event_ids": ["evt-1"]}
        resp = self.bd._post_metrics_backfill(start, end, cands)
        self.assertEqual(resp["updated"], 1)
        self.assertEqual(len(self.server.requests), 1)
        req = self.server.requests[0]
        self.assertEqual(req["path"], "/api/backfill/costs")
        self.assertEqual(req["headers"]["content-type"], "application/json")
        ts = req["headers"]["x-metrics-backfill-timestamp"]
        self.assertRegex(ts, r"^\d{10}$")
        expected = hmac.new(VECTOR_SECRET.encode(), ts.encode() + b"." + req["raw"], hashlib.sha256).hexdigest()
        self.assertEqual(req["headers"]["x-metrics-backfill-signature"], f"sha256={expected}")
        self.assertEqual(int(req["headers"]["content-length"]), len(req["raw"]))

    def test_http_error_logged_and_none(self):
        self.server.status = 401
        self.server.reply = {"detail": "invalid, missing or stale signature"}
        start = datetime(2026, 10, 7, 17, 0, tzinfo=UTC)
        self.assertIsNone(self.bd._post_metrics_backfill(start, start + timedelta(minutes=32), []))
        self.assertIn("metrics backfill POST HTTP 401: ", self.log_text())

    def test_network_error_returns_none(self):
        self.bd.METRICS_ENGINE_BASE_URL = "http://127.0.0.1:1"
        start = datetime(2026, 10, 7, 17, 0, tzinfo=UTC)
        self.assertIsNone(self.bd._post_metrics_backfill(start, start + timedelta(minutes=32), []))
        self.assertIn("metrics backfill POST error", self.log_text())


class TestBR02Payload(BridgeBackfillBase):
    def test_candidates_json_and_sql(self):
        start = datetime(2026, 10, 7, 17, 0, tzinfo=UTC)
        end = start + timedelta(minutes=32)
        t1 = start + timedelta(minutes=10, seconds=3, microseconds=120000)
        conn = self.use_conn(FakeConn(rows_for=lambda s, e: [_row(812345, t1, "4f6c", 0.255)]))
        self.server.reply = {"updated": 0, "updated_event_ids": []}
        self.assertEqual(self.bd._backfill_window(conn, start, end), 0)

        body = self.server.requests[0]["json"]
        self.assertEqual(body["window"], {"start": start.isoformat(), "end": end.isoformat()})
        self.assertEqual(body["candidates"], [{
            "cost_event_id": 812345, "session_id": "4f6c",
            "created_at": "2026-10-07T17:10:03.120000+00:00",
            "cost_cents": 0.255, "input_tokens": 750, "output_tokens": 360,
        }])
        sql, params = conn.executed[0]
        self.assertIn(CASE_SQL, " ".join(sql.split()))
        self.assertIn("session_id <> ''", sql)
        self.assertIn("ORDER BY created_at, id", sql)
        self.assertEqual(params, (start, end, 2001))
        self.assertNotRegex(sql, re.compile(r"\bmodel\b", re.I))

    def test_min_query_has_no_model(self):
        conn = FakeConn(min_created=datetime(2026, 5, 19, 10, 0, 7, tzinfo=UTC))
        self.assertEqual(self.bd._earliest_cost_event(conn), datetime(2026, 5, 19, 10, 0, 7, tzinfo=UTC))
        sql = conn.executed[0][0]
        self.assertIn("min(created_at)", sql)
        self.assertIn("session_id <> ''", sql)
        self.assertNotRegex(sql, re.compile(r"\bmodel\b", re.I))

    def test_naive_timestamp_treated_as_utc(self):
        naive = datetime(2026, 10, 7, 17, 5)
        conn = FakeConn(rows_for=lambda s, e: [_row(5, naive)])
        start = datetime(2026, 10, 7, 17, 0, tzinfo=UTC)
        cands = self.bd._fetch_cost_candidates(conn, start, start + timedelta(minutes=32), 10)
        self.assertEqual(cands[0]["created_at"], "2026-10-07T17:05:00+00:00")

    def test_rows_violating_contract_are_dropped(self):
        start = datetime(2026, 10, 7, 17, 0, tzinfo=UTC)
        t = start + timedelta(minutes=1)
        conn = FakeConn(rows_for=lambda s, e: [
            _row(1, t),
            (2, "x" * 101, t, 0.1, 1, 1),        # session_id too long for E-1
            (3, "s", t, None, 1, 1),             # NULL cost
            (4, "s", t, 0.1, None, 1),           # NULL tokens
            (5, "s", t, -1.0, 1, 1),             # negative cost
        ])
        cands = self.bd._fetch_cost_candidates(conn, start, start + timedelta(minutes=32), 10)
        self.assertEqual([c["cost_event_id"] for c in cands], [1])


class TestBR03SuccessLog(BridgeBackfillBase):
    def _window(self):
        start = datetime(2026, 10, 7, 17, 0, tzinfo=UTC)
        conn = self.use_conn(FakeConn(rows_for=lambda s, e: [_row(1, start + timedelta(minutes=3))]))
        return conn, start, start + timedelta(minutes=32)

    def test_updated_logged(self):
        conn, start, end = self._window()
        self.server.reply = {"updated": 2, "updated_event_ids": ["e1", "e2"]}
        self.assertEqual(self.bd._backfill_window(conn, start, end), 2)
        self.assertIn("metrics-engine: backfilled cost/tokens on 2 task_events rows", self.log_text())
        self.assertIn("candidates 1", self.log_text())
        self.assertIn("e1", self.log_text())

    def test_zero_not_logged(self):
        conn, start, end = self._window()
        self.server.reply = {"updated": 0, "updated_event_ids": []}
        self.assertEqual(self.bd._backfill_window(conn, start, end), 0)
        self.assertNotIn("backfilled", self.log_text())


class TestBR04NoSqlite(BridgeBackfillBase):
    def test_source_has_no_direct_sqlite_path(self):
        src = BRIDGE_PATH.read_text()
        for banned in ("metrics.sqlite", "METRICS_SQLITE_PATH", "METRICS_BACKFILL_DIRECT_SQLITE"):
            self.assertNotIn(banned, src)

    def test_sqlite_connect_never_called(self):
        now = datetime(2026, 10, 7, 18, 0, tzinfo=UTC)
        self.use_conn(FakeConn(rows_for=lambda s, e: [_row(1, s + timedelta(seconds=90))],
                               min_created=now - timedelta(hours=3)))
        self.server.reply = {"updated": 0, "updated_event_ids": []}
        # The bridge no longer imports sqlite3 at all (single-writer rule); patch the
        # stdlib module itself so any indirect use would still be caught.
        self.assertFalse(hasattr(self.bd, "sqlite3"))
        with mock.patch("sqlite3.connect", side_effect=AssertionError("sqlite used")) as spy:
            self.bd._run_metrics_backfill({}, now)
        spy.assert_not_called()
        self.assertGreater(len(self.server.requests), 0)


class TestBR05NoSecret(BridgeBackfillBase):
    def test_disabled_without_secret(self):
        self.bd.METRICS_BACKFILL_HMAC_SECRET = ""
        self.bd._backfill_disabled_logged["flag"] = False
        conn = self.use_conn(FakeConn(rows_for=lambda s, e: [_row(1, s)]))
        now = datetime(2026, 10, 7, 18, 0, tzinfo=UTC)
        self.assertEqual(self.bd._run_metrics_backfill({}, now), 0)
        self.assertEqual(self.bd._run_metrics_backfill({}, now), 0)
        self.assertEqual(self.server.requests, [])
        self.assertEqual(conn.executed, [])
        self.assertEqual(
            self.log_text().count("metrics backfill disabled: METRICS_BACKFILL_HMAC_SECRET not set"), 1)


class TestBR06Cursor(BridgeBackfillBase):
    def test_seed_advance_hold_done(self):
        now = datetime(2026, 5, 19, 12, 0, 0, tzinfo=UTC)
        conn = self.use_conn(FakeConn(
            rows_for=lambda s, e: [_row(1, s + timedelta(seconds=90))],
            min_created=datetime(2026, 5, 19, 10, 0, 7, 250000, tzinfo=UTC),
        ))
        state: dict = {}

        # Endpoint failing: cursor is seeded, then holds.
        self.server.status = 500
        self.server.reply = {"detail": "boom"}
        self.bd._run_metrics_backfill(state, now)
        self.assertEqual(state["metrics_backfill_catchup_cursor"], "2026-05-19T09:58:07+00:00")
        self.assertIn("metrics backfill catch-up seeded at 2026-05-19T09:58:07+00:00", self.log_text())
        self.assertNotIn("catch-up: cursor=", self.log_text())

        # Persisted to the state file as well.
        saved = self.bd.load_state()
        self.assertEqual(saved["metrics_backfill_catchup_cursor"], "2026-05-19T09:58:07+00:00")

        # Endpoint healthy: advances 30 min per chunk until it reaches the target, then the
        # cursor becomes a high-water mark at the rolling window's end minus the overlap.
        self.server.status = 200
        self.server.reply = {"updated": 0, "updated_event_ids": []}
        before = len(self.server.requests)
        self.bd._run_metrics_backfill(state, now)
        self.assertEqual(state["metrics_backfill_catchup_cursor"], "2026-05-19T11:57:55+00:00")
        self.assertIn("metrics backfill catch-up complete", self.log_text())
        catchup_windows = [r["json"]["window"] for r in self.server.requests[before:]][1:]
        self.assertEqual(catchup_windows[0]["start"], "2026-05-19T09:58:07+00:00")
        self.assertEqual(catchup_windows[0]["end"], "2026-05-19T10:30:07+00:00")
        self.assertEqual(catchup_windows[1]["start"], "2026-05-19T10:28:07+00:00")
        self.assertEqual(len(catchup_windows), 3)

        # Caught up: only the rolling window posts.
        before = len(self.server.requests)
        self.bd._run_metrics_backfill(state, now)
        self.assertEqual(len(self.server.requests) - before, 1)
        self.assertEqual(sum(1 for sql, _ in conn.executed if "min(created_at)" in sql), 1)

    def test_no_cost_events_sets_high_water_mark(self):
        self.use_conn(FakeConn(min_created=None))
        state: dict = {}
        self.bd._run_metrics_backfill(state, datetime(2026, 10, 7, 18, 0, tzinfo=UTC))
        self.assertEqual(state["metrics_backfill_catchup_cursor"], "2026-10-07T17:57:55+00:00")
        self.assertEqual(self.server.requests, [])

    def test_last_chunk_is_at_least_121_seconds(self):
        now = datetime(2026, 10, 7, 18, 0, 0, 900000, tzinfo=UTC)
        target = now - timedelta(seconds=5) - timedelta(minutes=32) - timedelta(seconds=60)
        cursor = (target - timedelta(microseconds=400000))
        self.use_conn(FakeConn(rows_for=lambda s, e: [_row(1, s + timedelta(seconds=1))]))
        state = {"metrics_backfill_catchup_cursor": cursor.isoformat()}
        self.server.reply = {"updated": 0, "updated_event_ids": []}
        self.bd._run_metrics_backfill(state, now)
        for req in self.server.requests:
            w = req["json"]["window"]
            width = datetime.fromisoformat(w["end"]) - datetime.fromisoformat(w["start"])
            self.assertGreaterEqual(width, timedelta(seconds=121))
        self.assertEqual(datetime.fromisoformat(state["metrics_backfill_catchup_cursor"]),
                         now - timedelta(seconds=5) - timedelta(seconds=120))



class TestM3HighWaterMark(BridgeBackfillBase):
    """Adversarial review M3: the catch-up cursor is a high-water mark, never a
    terminal "done", so a gap longer than the 32 min rolling window is revisited."""

    KEY = "metrics_backfill_catchup_cursor"
    T0 = datetime(2026, 10, 7, 12, 0, tzinfo=UTC)

    def conn_with_row_at(self, created: datetime) -> FakeConn:
        return self.use_conn(FakeConn(
            rows_for=lambda s, e: [_row(7, created)] if s <= created <= e else [],
            min_created=self.T0 - timedelta(minutes=10),
        ))

    def windows_covering(self, created: datetime) -> list[dict]:
        out = []
        for req in self.server.requests:
            w = req["json"]["window"]
            if datetime.fromisoformat(w["start"]) <= created <= datetime.fromisoformat(w["end"]):
                out.append(w)
        return out

    def test_bridge_down_longer_than_rolling_window_is_caught_up(self):
        gap_row = self.T0 + timedelta(hours=1)
        self.conn_with_row_at(gap_row)
        self.server.reply = {"updated": 0, "updated_event_ids": []}
        state: dict = {}
        self.bd._run_metrics_backfill(state, self.T0)  # seeds and catches up
        self.assertEqual(self.windows_covering(gap_row), [])

        # Bridge down for 3 h; the row at T0+1h is far outside the next rolling window.
        self.bd._run_metrics_backfill(state, self.T0 + timedelta(hours=3))
        self.assertEqual(len(self.windows_covering(gap_row)), 1)
        self.assertNotEqual(state[self.KEY], "done")

    def test_metrics_engine_outage_holds_the_mark(self):
        gap_row = self.T0 + timedelta(minutes=20)
        self.conn_with_row_at(gap_row)
        self.server.reply = {"updated": 0, "updated_event_ids": []}
        state: dict = {}
        self.bd._run_metrics_backfill(state, self.T0)

        # metrics-engine down for an hour: every POST that would cover the row fails,
        # so the mark may cross empty chunks but never the unprocessed row (a window
        # starting at the mark only updates from mark + 60 s, the trimmed edge).
        self.server.status = 500
        self.server.reply = {"detail": "down"}
        for minutes in (30, 45, 60):
            self.bd._run_metrics_backfill(state, self.T0 + timedelta(minutes=minutes))
            self.assertLessEqual(datetime.fromisoformat(state[self.KEY]) + timedelta(seconds=60),
                                 gap_row)

        self.server.status = 200
        self.server.reply = {"updated": 1, "updated_event_ids": ["e"]}
        before = len(self.server.requests)
        self.bd._run_metrics_backfill(state, self.T0 + timedelta(minutes=90))
        later = self.server.requests[before:]
        covered = [r for r in later
                   if datetime.fromisoformat(r["json"]["window"]["start"]) <= gap_row
                   <= datetime.fromisoformat(r["json"]["window"]["end"])]
        self.assertEqual(len(covered), 1)

    def test_legacy_done_migrates_to_rolling_start(self):
        now = self.T0
        rolling_end = now - timedelta(seconds=5)
        # Rolling POST fails: the mark is exactly now - rolling window.
        self.use_conn(FakeConn(rows_for=lambda s, e: [_row(1, s + timedelta(seconds=90))]))
        self.server.status = 500
        self.server.reply = {"detail": "down"}
        state = {self.KEY: "done"}
        self.bd._run_metrics_backfill(state, now)
        self.assertEqual(datetime.fromisoformat(state[self.KEY]),
                         rolling_end - timedelta(minutes=32))
        self.assertEqual(self.bd.load_state()[self.KEY], state[self.KEY])
        self.assertIn("migrated legacy 'done'", self.log_text())

        # Rolling POST succeeds: the mark moves to rolling_end - overlap.
        self.server.status = 200
        self.server.reply = {"updated": 0, "updated_event_ids": []}
        state = {self.KEY: "done"}
        self.bd._run_metrics_backfill(state, now)
        self.assertEqual(datetime.fromisoformat(state[self.KEY]),
                         rolling_end - timedelta(seconds=120))

    def test_steady_state_scans_only_the_rolling_window(self):
        conn = self.use_conn(FakeConn(rows_for=lambda s, e: []))
        state = {self.KEY: (self.T0 - timedelta(minutes=1)).isoformat()}
        for i in range(5):
            self.bd._run_metrics_backfill(state, self.T0 + timedelta(seconds=30 * i))
        scans = [p for sql, p in conn.executed if "min(created_at)" not in sql]
        self.assertEqual(len(scans), 5)  # one rolling scan per cycle, no catch-up scans


class TestBR07Split(BridgeBackfillBase):
    def test_overflow_splits_with_overlap(self):
        start = datetime(2026, 10, 7, 17, 0, tzinfo=UTC)
        end = start + timedelta(minutes=32)

        def rows_for(s, e):
            n = 2001 if (s, e) == (start, end) else 10
            return [_row(i + 1, s + timedelta(milliseconds=i)) for i in range(n)]

        conn = self.use_conn(FakeConn(rows_for=rows_for))
        self.server.reply = {"updated": 0, "updated_event_ids": []}
        self.assertEqual(self.bd._backfill_window(conn, start, end), 0)
        self.assertEqual(len(self.server.requests), 2)
        w1 = self.server.requests[0]["json"]["window"]
        w2 = self.server.requests[1]["json"]["window"]
        mid = start + timedelta(minutes=16)
        self.assertEqual(w1, {"start": start.isoformat(), "end": (mid + timedelta(seconds=60)).isoformat()})
        self.assertEqual(w2, {"start": (mid - timedelta(seconds=60)).isoformat(), "end": end.isoformat()})
        overlap = datetime.fromisoformat(w1["end"]) - datetime.fromisoformat(w2["start"])
        self.assertEqual(overlap, timedelta(seconds=120))

    def test_depth_limit_skips(self):
        start = datetime(2026, 10, 7, 17, 0, tzinfo=UTC)
        conn = self.use_conn(FakeConn(
            rows_for=lambda s, e: [_row(i + 1, s) for i in range(2001)]))
        self.assertEqual(self.bd._backfill_window(conn, start, start + timedelta(minutes=32)), 0)
        self.assertEqual(self.server.requests, [])
        self.assertIn("has >2000 cost_events, skipped", self.log_text())


class TestBR08PgError(BridgeBackfillBase):
    def test_psycopg2_error_drops_connection(self):
        conn = self.use_conn(FakeConn(raise_exc=psycopg2.OperationalError("server closed the connection")))
        result = self.bd._run_metrics_backfill({}, datetime(2026, 10, 7, 18, 0, tzinfo=UTC))
        self.assertEqual(result, 0)
        self.assertIsNone(self.bd._eco_conn_holder["conn"])
        self.assertEqual(conn.close_calls, 1)


class TestBR09Disabled(BridgeBackfillBase):
    def test_enabled_zero_is_noop(self):
        bd = load_bridge(METRICS_BACKFILL_HMAC_SECRET=VECTOR_SECRET, METRICS_BACKFILL_ENABLED="0")
        self.assertFalse(bd.METRICS_BACKFILL_ENABLED)
        bd.METRICS_ENGINE_BASE_URL = self.server.base_url
        conn = FakeConn(rows_for=lambda s, e: [_row(1, s)])
        bd._eco_conn_holder["conn"] = conn
        with mock.patch.object(bd, "_get_economics_conn", wraps=bd._get_economics_conn) as get_conn:
            self.assertEqual(bd._run_metrics_backfill({}, datetime(2026, 10, 7, 18, 0, tzinfo=UTC)), 0)
        get_conn.assert_not_called()
        self.assertEqual(conn.executed, [])
        self.assertEqual(self.server.requests, [])


class TestBR11RateLimit(BridgeBackfillBase):
    def setUp(self) -> None:
        super().setUp()
        self.now = datetime(2026, 10, 7, 18, 0, tzinfo=UTC)
        self.rolling_start = self.now - timedelta(seconds=5) - timedelta(minutes=32)
        self.cursor0 = self.now - timedelta(days=10)

    def test_four_posts_when_every_chunk_non_empty(self):
        rs = self.rolling_start
        self.use_conn(FakeConn(rows_for=lambda s, e: [] if s >= rs else [_row(1, s + timedelta(seconds=90))]))
        state = {"metrics_backfill_catchup_cursor": self.cursor0.isoformat()}
        self.server.reply = {"updated": 0, "updated_event_ids": []}
        self.bd._run_metrics_backfill(state, self.now)
        self.assertEqual(len(self.server.requests), 4)
        self.assertEqual(datetime.fromisoformat(state["metrics_backfill_catchup_cursor"]),
                         self.cursor0 + timedelta(hours=2))

    def test_48_scans_when_every_chunk_empty(self):
        conn = self.use_conn(FakeConn(rows_for=lambda s, e: []))
        state = {"metrics_backfill_catchup_cursor": self.cursor0.isoformat()}
        self.bd._run_metrics_backfill(state, self.now)
        self.assertEqual(self.server.requests, [])
        candidate_scans = [p for sql, p in conn.executed if "min(created_at)" not in sql]
        self.assertEqual(len(candidate_scans), 1 + 48)  # rolling window + 48 catch-up chunks
        self.assertEqual(datetime.fromisoformat(state["metrics_backfill_catchup_cursor"]),
                         self.cursor0 + timedelta(hours=24))


class TestBR12NoCutoff(BridgeBackfillBase):
    def test_source_has_no_cutoff(self):
        src = BRIDGE_PATH.read_text()
        self.assertNotIn("METRICS_BACKFILL_CATCHUP_FROM", src)
        self.assertNotIn("2026-09-28", src)

    def test_progress_line_after_advancing_cycle(self):
        self.use_conn(FakeConn(rows_for=lambda s, e: []))
        now = datetime(2026, 10, 7, 18, 0, tzinfo=UTC)
        state = {"metrics_backfill_catchup_cursor": (now - timedelta(days=3)).isoformat()}
        self.bd._run_metrics_backfill(state, now)
        text = self.log_text()
        self.assertIn("metrics backfill catch-up: cursor=", text)
        self.assertIn("posts=0 scans=48", text)


if __name__ == "__main__":
    unittest.main()
