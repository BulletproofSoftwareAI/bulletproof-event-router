"""No hard-coded Postgres credential; the bridge takes its password from the environment
and fails closed when a Postgres mirror is configured without one.

This file must never contain the literal substring that CR-01 greps for, so the
pattern is written as the equivalent regex ``password[=]``.
"""
from __future__ import annotations

import ast
import hashlib
import os
import re
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from _load import BRIDGE_PATH, PYTHON, REPO_ROOT, RUNTIME_DIR, load_bridge
from test_launch_bridge import run_dry

BANNED_RE = "password[=]"


class TestCR01NoPasswordInDsnSyntax(unittest.TestCase):
    def test_runtime_and_tests_clean(self):
        pattern = re.compile(BANNED_RE)
        files = [*sorted(RUNTIME_DIR.iterdir()), *sorted(Path(__file__).parent.glob("*.py"))]
        offenders = [str(p) for p in files if p.is_file() and pattern.search(p.read_text())]
        self.assertEqual(offenders, [])


class TestCR02FailClosed(unittest.TestCase):
    def test_require_is_first_statement_of_main_loop(self):
        tree = ast.parse(BRIDGE_PATH.read_text())
        main = next(n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == "main_loop")
        first = main.body[0]
        self.assertIsInstance(first, ast.Expr)
        self.assertEqual(getattr(first.value.func, "id", None), "_require_pg_credentials")

    def test_exit_78_when_dsn_set_without_password(self):
        # Safety: never start a bridge whose main_loop could run past the credential check.
        self.test_require_is_first_statement_of_main_loop()
        tmp = tempfile.mkdtemp(prefix="obs-bridge-cr02-")
        env = {k: v for k, v in os.environ.items()
               if k not in ("OBSERVABILITY_BRIDGE_PG_PASSWORD", "DATA_PLANE_DSN", "ECONOMICS_DSN")}
        env.update({
            "CLAUDE_CONFIG_DIR": tmp,
            "BRIDGE_STATE": os.path.join(tmp, "state.json"),
            "BRIDGE_LOG_PATH": os.path.join(tmp, "bridge.log"),
            "DATA_PLANE_DSN": "host=127.0.0.1 port=1 user=obs_bridge dbname=data_plane",
            "RUNTIME_SECURITY_URL": "http://127.0.0.1:1",
            "EVENT_ROUTER_BASE_URL": "http://127.0.0.1:1",
            "METRICS_ENGINE_BASE_URL": "http://127.0.0.1:1",
            "METRICS_BACKFILL_ENABLED": "0",
            "N8N_API_KEY": "",
            "NOTIFY_SCRIPT": "",
        })
        proc = subprocess.run([PYTHON, str(BRIDGE_PATH)], env=env, capture_output=True,
                              text=True, timeout=30)
        self.assertEqual(proc.returncode, 78, proc.stderr)
        self.assertIn("OBSERVABILITY_BRIDGE_PG_PASSWORD is not set", proc.stderr)


class TestCR03PasswordKwarg(unittest.TestCase):
    def test_economics_conn_gets_password_kwarg(self):
        bd = load_bridge(OBSERVABILITY_BRIDGE_PG_PASSWORD="test-only-value",
                         ECONOMICS_DSN="host=127.0.0.1 user=obs_bridge dbname=agent_economics")
        bd._eco_conn_holder["conn"] = None
        with mock.patch.object(bd.psycopg2, "connect") as connect:
            bd._get_economics_conn()
        call = connect.call_args
        self.assertEqual(call.args, (bd.ECONOMICS_DSN,))
        self.assertEqual(call.kwargs["password"], "test-only-value")

    def test_pg_connect_without_password_passes_no_kwarg(self):
        bd = load_bridge(DATA_PLANE_DSN="host=127.0.0.1 dbname=x")
        with mock.patch.object(bd.psycopg2, "connect") as connect:
            bd._pg_connect(bd.PG_DSN)
        self.assertEqual(connect.call_args.kwargs, {})

    def test_require_allows_dsn_that_carries_its_own_password(self):
        bd = load_bridge(DATA_PLANE_DSN="host=127.0.0.1 user=obs_bridge password =dummy-test dbname=x")
        bd._require_pg_credentials()  # does not exit

    def test_require_passes_when_no_postgres_mirror_is_configured(self):
        bd = load_bridge()
        bd._require_pg_credentials()  # mirrors off: no password needed, no exit

    def test_require_exits_78_and_logs(self):
        bd = load_bridge(ECONOMICS_DSN="host=127.0.0.1 user=obs_bridge dbname=agent_economics")
        with self.assertRaises(SystemExit) as ctx, mock.patch("sys.stderr") as err:
            bd._require_pg_credentials()
        self.assertEqual(ctx.exception.code, 78)
        written = "".join(c.args[0] for c in err.write.call_args_list)
        self.assertIn("FATAL: OBSERVABILITY_BRIDGE_PG_PASSWORD is not set", written)
        self.assertIn("refusing to start", Path(bd.LOG_PATH).read_text())

    def test_no_bare_psycopg2_connect_calls_remain(self):
        src = BRIDGE_PATH.read_text()
        self.assertEqual(src.count("psycopg2.connect("), 1)  # only inside _pg_connect
        self.assertEqual(src.count("_pg_connect("), 3)       # definition + economics + lineage


class TestCR04DryRun(unittest.TestCase):
    def test_dry_run_reports_pg_password_key(self):
        proc = run_dry(["OBSERVABILITY_BRIDGE_PG_PASSWORD=dummy-pg-value"])
        self.assertEqual(proc.returncode, 0, proc.stderr)
        self.assertIn("present: OBSERVABILITY_BRIDGE_PG_PASSWORD", proc.stdout)
        self.assertNotIn("dummy-pg-value", proc.stdout + proc.stderr)


@unittest.skipUnless(os.environ.get("OBS_OLD_PG_LITERAL_SHA256"),
                     "operator check: set OBS_OLD_PG_LITERAL_SHA256 to the sha256 of a retired literal")
class TestCR05OldLiteralAbsent(unittest.TestCase):
    """Operator check: a retired credential literal (given only as its sha256) is absent."""

    TOKENIZERS = (
        re.compile(r"[^A-Za-z0-9_]+"),
        re.compile(r"[\s\"']+"),
        re.compile(r"[\s\"'=@:/,;()]+"),
    )

    def test_no_tracked_file_contains_old_literal(self):
        expected = os.environ["OBS_OLD_PG_LITERAL_SHA256"].strip().lower()
        self.assertRegex(expected, r"^[0-9a-f]{64}$")
        listed = subprocess.run(["git", "-C", str(REPO_ROOT), "ls-files"], capture_output=True,
                                text=True, timeout=60).stdout.split("\n")
        hits = []
        for rel in filter(None, listed):
            path = REPO_ROOT / rel
            if not path.is_file() or path.stat().st_size > 5_000_000:
                continue
            text = path.read_bytes().decode("utf-8", "replace")
            tokens = set()
            for tok in self.TOKENIZERS:
                tokens.update(t for t in tok.split(text) if t)
            if any(hashlib.sha256(t.encode("utf-8")).hexdigest() == expected for t in tokens):
                hits.append(rel)
        self.assertEqual(hits, [], "old Postgres literal found (file names only)")


class TestCR06DsnDefaults(unittest.TestCase):
    def test_postgres_mirrors_are_off_by_default(self):
        bd = load_bridge()
        self.assertEqual(bd.PG_DSN, "")
        self.assertEqual(bd.ECONOMICS_DSN, "")
        self.assertEqual(bd.PG_PASSWORD, "")
        self.assertEqual(bd.RUNTIME_SECURITY_URL, "")
        self.assertIsNone(bd._open_lineage_conn())


class TestCR07NoBackupFiles(unittest.TestCase):
    def test_no_bak_files_in_runtime(self):
        self.assertEqual([p.name for p in RUNTIME_DIR.iterdir() if ".bak" in p.name], [])


if __name__ == "__main__":
    unittest.main()
