"""The bridge must survive a lineage Postgres that is down when it starts.

Regression for the 2026-11-04 release audit (B7): ``main_loop`` opened the
DATA_PLANE_DSN connection outside the loop's try, so a Postgres that was down at
start killed the daemon with an unhandled OperationalError, against the documented
"a dead downstream is never fatal". The fix retries the connection every cycle and
holds the router cursor while lineage is configured but unreachable, so no event is
mirrored without its lineage row.
"""
from __future__ import annotations

import socket
import unittest

from _load import load_bridge


def _closed_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class _Stop(BaseException):
    """Raised by the fake sleep to end main_loop after a few cycles."""


class TestLineageDownAtStartup(unittest.TestCase):
    def test_bridge_keeps_cycling_and_holds_cursor(self):
        dsn = f"host=127.0.0.1 port={_closed_port()} dbname=lineage user=bridge connect_timeout=2"
        bridge = load_bridge(DATA_PLANE_DSN=dsn, OBSERVABILITY_BRIDGE_PG_PASSWORD="EXAMPLE-not-a-secret")
        calls = {"fetch": 0, "batch_conns": []}
        row = {k: None for k in bridge._ROW_FIELDS}
        row["id"] = 1

        def fetch(last_rowid):
            calls["fetch"] += 1
            return [row]

        def batch(rows, state, pg_conn):
            calls["batch_conns"].append(pg_conn)
            state["last_rowid"] = rows[-1]["id"]
            return len(rows)

        sleeps = {"n": 0}
        real_time = bridge.time

        class FakeTime:
            time = staticmethod(real_time.time)

            @staticmethod
            def sleep(_s):
                sleeps["n"] += 1
                if sleeps["n"] >= 6:
                    raise _Stop

        bridge.fetch_new_rows = fetch
        bridge.process_batch = batch
        bridge.notify = lambda *a, **k: None
        bridge.notify_when_online = lambda *a, **k: None
        bridge.sync_workflow_health = lambda: 0
        bridge._recompute_economics_rate = lambda: None
        bridge._run_metrics_backfill = lambda *a, **k: 0
        bridge.time = FakeTime
        try:
            with self.assertRaises(_Stop):
                bridge.main_loop()
        finally:
            bridge.time = real_time

        log_text = open(bridge.LOG_PATH, encoding="utf-8").read()
        self.assertIn("postgres", log_text.lower())
        # The loop ran more than one cycle instead of dying at startup ...
        self.assertGreaterEqual(sleeps["n"], 2)
        # ... and never mirrored a row without its lineage connection (cursor held).
        self.assertEqual(calls["batch_conns"], [])
        self.assertEqual(bridge.load_state().get("last_rowid", 0), 0)


if __name__ == "__main__":
    unittest.main()
