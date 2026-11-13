"""Runtime scripts talk to the router API and never open its database file."""
from __future__ import annotations

import ast
import json
import os
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from _load import (PRUNE_CLIENT_PATH, PRUNE_LAUNCHER_PATH, PYTHON, RUNTIME_DIR, CaptureServer,
                   load_bridge)

ROUTER_DB_NAME = "dead-letter-queue.sqlite"


class TestNoRuntimeScriptOpensTheDatabase(unittest.TestCase):
    """Static guard for the single-writer rule (the 2026-10 exit-135 corruption)."""

    def test_no_sqlite_import_in_runtime_python(self):
        for path in sorted(RUNTIME_DIR.glob("*.py")):
            tree = ast.parse(path.read_text())
            for node in ast.walk(tree):
                if isinstance(node, ast.Import):
                    names = [a.name for a in node.names]
                elif isinstance(node, ast.ImportFrom):
                    names = [node.module or ""]
                else:
                    continue
                self.assertFalse(any(n.split(".")[0] == "sqlite3" for n in names),
                                 f"{path.name} imports sqlite3")

    def test_no_runtime_file_names_the_router_db_or_execs_into_the_container(self):
        # Every source file under runtime/, at any depth; bytecode caches are not sources.
        sources = [p for p in RUNTIME_DIR.rglob("*")
                   if p.is_file() and "__pycache__" not in p.parts and p.suffix != ".pyc"]
        self.assertTrue(sources, "no runtime sources found")
        for path in sorted(sources):
            src = path.read_text()
            self.assertNotIn(ROUTER_DB_NAME, src, path.name)
            self.assertNotIn("EVENT_ROUTER_DB", src, path.name)
            self.assertNotIn("sqlite3 ", src, path.name)  # the sqlite3 CLI
            self.assertNotIn("EVENT_ROUTER_CONTAINER", src, path.name)


class TestBridgeReadsThroughTheApi(unittest.TestCase):
    def setUp(self) -> None:
        self.server = CaptureServer().__enter__()
        self.addCleanup(self.server.__exit__, None, None, None)

    def _bridge(self, **env):
        env.setdefault("EVENT_ROUTER_BASE_URL", self.server.base_url)
        return load_bridge(**env)

    def test_fetch_new_rows_uses_after_id_cursor_and_token(self):
        bd = self._bridge(EVENT_ROUTER_TOKEN="EXAMPLE-router-token")
        self.server.reply = {"events": [
            {"id": 43, "event_id": "e43", "correlation_id": "c", "category": "agent", "type": "dispatch",
             "timestamp": "2026-10-29T00:00:01+00:00", "payload_json": "{}", "matched_rules": "[]"},
            {"id": 42, "event_id": "e42", "correlation_id": None, "category": "session", "type": "start",
             "timestamp": "2026-10-29T00:00:00+00:00"},
            {"id": 41, "event_id": "old"},  # at/below the cursor: never re-processed
        ], "count": 3}
        rows = bd.fetch_new_rows(41)
        self.assertEqual([r["id"] for r in rows], [42, 43])
        self.assertEqual(set(rows[0]), {"id", "event_id", "correlation_id", "category", "type", "timestamp"})
        req = self.server.requests[0]
        self.assertEqual(req["method"], "GET")
        self.assertEqual(req["path"], "/events")
        self.assertIn("after_id=41", req["query"])
        self.assertIn("limit=500", req["query"])
        self.assertEqual(req["headers"]["authorization"], "Bearer EXAMPLE-router-token")

    def test_token_file_fallback(self):
        tmp = tempfile.mkdtemp()
        token_file = Path(tmp) / "token"
        token_file.write_text("EXAMPLE-file-token\n")
        bd = self._bridge(EVENT_ROUTER_TOKEN_FILE=str(token_file))
        self.server.reply = {"events": []}
        self.assertEqual(bd.fetch_new_rows(0), [])
        self.assertEqual(self.server.requests[0]["headers"]["authorization"], "Bearer EXAMPLE-file-token")

    def test_state_and_token_paths_resolve_under_claude_config_dir(self):
        # HOME and CLAUDE_CONFIG_DIR are two different temp dirs, and neither BRIDGE_STATE
        # nor EVENT_ROUTER_TOKEN(_FILE) is set, so only CLAUDE_CONFIG_DIR can supply the
        # defaults. A bridge that ignored it would fall back to the (empty) HOME.
        cfg = Path(tempfile.mkdtemp(prefix="bridge-cfg-"))
        home = Path(tempfile.mkdtemp(prefix="bridge-home-"))
        (cfg / "state").mkdir()
        (cfg / "state" / "event-router-token").write_text("EXAMPLE-cfgdir-token\n")
        bd = self._bridge(CLAUDE_CONFIG_DIR=str(cfg), HOME=str(home), BRIDGE_STATE=None,
                          EVENT_ROUTER_TOKEN=None, EVENT_ROUTER_TOKEN_FILE=None)
        self.assertEqual(bd.CLAUDE_DIR, cfg)
        self.assertEqual(bd.STATE_PATH, cfg / "observability" / "bridge-state.json")
        self.assertEqual(bd.EVENTS_DIR, cfg / "events")
        self.assertEqual(bd.EVENT_ROUTER_TOKEN, "EXAMPLE-cfgdir-token")
        # The resolved token is what actually goes on the wire.
        self.server.reply = {"events": []}
        self.assertEqual(bd.fetch_new_rows(0), [])
        self.assertEqual(self.server.requests[0]["headers"]["authorization"], "Bearer EXAMPLE-cfgdir-token")
        # save_state writes under CLAUDE_CONFIG_DIR, never under HOME.
        bd.save_state({"last_rowid": 3})
        self.assertTrue((cfg / "observability" / "bridge-state.json").is_file())
        self.assertFalse((home / ".claude").exists())

    def test_http_error_raises_and_holds_cursor(self):
        bd = self._bridge()
        self.server.status = 401
        self.server.reply = {"detail": "Unauthorized"}
        with self.assertRaises(bd.RouterReadError):
            bd.fetch_new_rows(7)

    def test_router_down_raises(self):
        bd = load_bridge(EVENT_ROUTER_BASE_URL="http://127.0.0.1:1")
        with self.assertRaises(bd.RouterReadError):
            bd.fetch_new_rows(0)

    def test_sqlite_is_not_even_imported(self):
        bd = self._bridge()
        self.assertFalse(hasattr(bd, "sqlite3"))

    def test_process_batch_without_postgres_advances_cursor(self):
        bd = self._bridge()
        state = {"last_rowid": 0}
        rows = [{"id": 5, "event_id": "e", "correlation_id": "c", "category": "agent", "type": "dispatch",
                 "timestamp": "2000-01-01T00:00:00+00:00"}]
        with mock.patch.object(bd, "_rs_post") as rs:
            self.assertEqual(bd.process_batch(rows, state, None), 1)
        self.assertEqual(state["last_rowid"], 5)
        rs.assert_not_called()  # stale event: no runtime-security signal

    def test_workflow_health_post_carries_token_and_hmac(self):
        bd = self._bridge(EVENT_ROUTER_TOKEN="EXAMPLE-router-token",
                          WORKFLOW_HEALTH_HMAC_SECRET="EXAMPLE-hmac")
        self.server.reply = {"updated": True}
        self.assertTrue(bd._post_workflow_health("wf one", {"last_status": "success"}))
        req = self.server.requests[0]
        self.assertEqual(req["path"], "/workflows/wf%20one/health")
        self.assertEqual(req["headers"]["authorization"], "Bearer EXAMPLE-router-token")
        self.assertTrue(req["headers"]["x-workflow-health-signature"].startswith("sha256="))

    def test_runtime_security_off_when_url_blank(self):
        bd = self._bridge()
        with mock.patch.object(bd, "_http_json") as http:
            self.assertIsNone(bd.provision_session("abc"))
        http.assert_not_called()


class TestPruneClient(unittest.TestCase):
    def setUp(self) -> None:
        self.server = CaptureServer().__enter__()
        self.addCleanup(self.server.__exit__, None, None, None)
        self.tmp = tempfile.mkdtemp(prefix="prune-client-")
        self.log = Path(self.tmp) / "logs" / "event-db-prune.log"

    def run_client(self, *args: str, launcher: bool = False, **env: str) -> subprocess.CompletedProcess:
        base = {k: v for k, v in os.environ.items()
                if not k.startswith("EVENT_ROUTER") and k not in ("EVENT_PRUNE_LOG", "CLAUDE_CONFIG_DIR")}
        base.update({"EVENT_ROUTER_BASE_URL": self.server.base_url, "CLAUDE_CONFIG_DIR": self.tmp,
                     "PRUNE_PYTHON": PYTHON})
        base.update(env)
        cmd = (["/bin/bash", str(PRUNE_LAUNCHER_PATH)] if launcher else [PYTHON, str(PRUNE_CLIENT_PATH)])
        return subprocess.run([*cmd, *args], env=base, capture_output=True, text=True, timeout=30)

    def ok_reply(self, over_cap: bool = False) -> dict:
        return {"summary": "policy=30d/100MB from test; retention-deleted 3", "over_cap": over_cap,
                "policy": {"max_db_size_mb": 100}, "deleted": {"routing_log": 3}}

    def test_posts_admin_prune_with_admin_token_and_logs(self):
        self.server.reply = self.ok_reply()
        proc = self.run_client(EVENT_ROUTER_ADMIN_TOKEN="EXAMPLE-admin", EVENT_ROUTER_TOKEN="EXAMPLE-ingest")
        self.assertEqual(proc.returncode, 0, proc.stderr)
        self.assertIn("prune-event-db: policy=30d/100MB", proc.stdout)
        req = self.server.requests[0]
        self.assertEqual((req["method"], req["path"]), ("POST", "/admin/prune"))
        self.assertIn("dry_run=false", req["query"])
        self.assertEqual(req["headers"]["authorization"], "Bearer EXAMPLE-admin")
        self.assertIn("[api] policy=30d/100MB", self.log.read_text())
        self.assertNotIn("EXAMPLE", self.log.read_text() + proc.stdout + proc.stderr)

    def test_dry_run_through_the_launcher_uses_ingest_token(self):
        self.server.reply = self.ok_reply()
        proc = self.run_client("--dry-run", launcher=True, EVENT_ROUTER_TOKEN="EXAMPLE-ingest")
        self.assertEqual(proc.returncode, 0, proc.stderr)
        req = self.server.requests[0]
        self.assertIn("dry_run=true", req["query"])
        self.assertEqual(req["headers"]["authorization"], "Bearer EXAMPLE-ingest")

    def test_over_cap_exits_1(self):
        self.server.reply = self.ok_reply(over_cap=True)
        self.assertEqual(self.run_client(EVENT_ROUTER_TOKEN="x").returncode, 1)

    def test_unauthorised_exits_2_with_hint(self):
        self.server.status = 401
        self.server.reply = {"detail": "Unauthorized"}
        proc = self.run_client()
        self.assertEqual(proc.returncode, 2)
        self.assertIn("unauthorised", proc.stderr)
        self.assertIn("FAILED", self.log.read_text())

    def test_router_down_exits_2(self):
        proc = self.run_client(EVENT_ROUTER_BASE_URL="http://127.0.0.1:1", EVENT_PRUNE_LOG="-")
        self.assertEqual(proc.returncode, 2)
        self.assertFalse(self.log.exists())

    def test_busy_exits_2(self):
        self.server.status = 409
        self.server.reply = {"detail": "a prune is already running"}
        proc = self.run_client(EVENT_ROUTER_TOKEN="x")
        self.assertEqual(proc.returncode, 2)
        self.assertIn("already running", proc.stderr)


class TestOtherClientsSendTheToken(unittest.TestCase):
    def setUp(self) -> None:
        self.server = CaptureServer().__enter__()
        self.addCleanup(self.server.__exit__, None, None, None)

    def _env(self, **extra: str) -> dict:
        env = {k: v for k, v in os.environ.items() if not k.startswith("EVENT_ROUTER")}
        env.update(extra)
        return env

    def test_hook_dispatch_sends_bearer_token(self):
        self.server.reply = {"status": "queued"}
        payload = json.dumps({"session_id": "s1", "hook_event_name": "SessionStart", "cwd": "/tmp"})
        proc = subprocess.run(
            [PYTHON, str(RUNTIME_DIR / "hook-dispatch.py")], input=payload, text=True,
            capture_output=True, timeout=30,
            env=self._env(EVENT_ROUTER_URL=f"{self.server.base_url}/events",
                          EVENT_ROUTER_TOKEN="EXAMPLE-hook-token"),
        )
        self.assertEqual(proc.returncode, 0, proc.stderr)
        posts = [r for r in self.server.requests if r["path"] == "/events"]
        self.assertTrue(posts, "hook-dispatch did not post an event")
        self.assertEqual(posts[0]["headers"]["authorization"], "Bearer EXAMPLE-hook-token")

    def test_hook_dispatch_reads_default_token_file_under_scrubbed_env(self):
        # Claude Code may run hooks under `env -i`; the token file default still works.
        self.server.reply = {"status": "queued"}
        cfg = Path(tempfile.mkdtemp(prefix="hook-cfg-"))
        (cfg / "state").mkdir()
        (cfg / "state" / "event-router-token").write_text("EXAMPLE-file-token\n")
        payload = json.dumps({"session_id": "s2", "hook_event_name": "SessionStart", "cwd": "/tmp"})
        proc = subprocess.run(
            [PYTHON, str(RUNTIME_DIR / "hook-dispatch.py")], input=payload, text=True,
            capture_output=True, timeout=30,
            env={"PATH": "/usr/bin:/bin", "HOME": str(cfg), "CLAUDE_CONFIG_DIR": str(cfg),
                 "EVENT_ROUTER_URL": f"{self.server.base_url}/events"},
        )
        self.assertEqual(proc.returncode, 0, proc.stderr)
        posts = [r for r in self.server.requests if r["path"] == "/events"]
        self.assertTrue(posts)
        self.assertEqual(posts[0]["headers"]["authorization"], "Bearer EXAMPLE-file-token")

    def _run_hook_with_token_file(self, mode: int) -> subprocess.CompletedProcess:
        self.server.reply = {"status": "queued"}
        cfg = Path(tempfile.mkdtemp(prefix="hook-perm-"))
        (cfg / "state").mkdir()
        token_file = cfg / "state" / "event-router-token"
        token_file.write_text(self.PERM_TOKEN + "\n")
        os.chmod(token_file, mode)
        payload = json.dumps({"session_id": "s3", "hook_event_name": "SessionStart", "cwd": "/tmp"})
        proc = subprocess.run(
            [PYTHON, str(RUNTIME_DIR / "hook-dispatch.py")], input=payload, text=True,
            capture_output=True, timeout=30,
            env={"PATH": "/usr/bin:/bin", "HOME": str(cfg), "CLAUDE_CONFIG_DIR": str(cfg),
                 "EVENT_ROUTER_URL": f"{self.server.base_url}/events"},
        )
        self.token_file = token_file
        return proc

    PERM_TOKEN = "EXAMPLE-perm-secret-7f3a"

    def test_hook_dispatch_warns_once_on_group_or_world_readable_token_file(self):
        for mode in (0o644, 0o640, 0o604):
            with self.subTest(mode=oct(mode)):
                self.server.requests.clear()
                proc = self._run_hook_with_token_file(mode)
                # Advisory only: the hook still succeeds and still sends the token.
                self.assertEqual(proc.returncode, 0)
                posts = [r for r in self.server.requests if r["path"] == "/events"]
                self.assertTrue(posts, "hook-dispatch did not post an event")
                self.assertEqual(posts[0]["headers"]["authorization"], f"Bearer {self.PERM_TOKEN}")
                # Exactly one warning line, naming the path and the fix ...
                lines = [ln for ln in proc.stderr.splitlines() if "readable by group or others" in ln]
                self.assertEqual(len(lines), 1, "expected exactly one permission warning")
                self.assertIn(str(self.token_file), lines[0])
                self.assertIn("chmod 600", lines[0])
                self.assertIn(f"{mode:04o}", lines[0])
                # ... and the token itself never appears on either stream.
                self.assertFalse(self.PERM_TOKEN in proc.stderr, "token leaked to stderr")
                self.assertFalse(self.PERM_TOKEN in proc.stdout, "token leaked to stdout")

    def test_hook_dispatch_is_silent_on_a_0600_token_file(self):
        proc = self._run_hook_with_token_file(0o600)
        self.assertEqual(proc.returncode, 0)
        self.assertEqual(proc.stderr, "")
        posts = [r for r in self.server.requests if r["path"] == "/events"]
        self.assertTrue(posts, "hook-dispatch did not post an event")

    def test_emit_event_sends_bearer_token_without_it_in_argv(self):
        self.server.reply = {"status": "queued"}
        src = (RUNTIME_DIR / "emit-event.sh").read_text()
        self.assertNotIn('-H "Authorization', src)  # token must not be a curl argument
        proc = subprocess.run(
            ["/bin/bash", str(RUNTIME_DIR / "emit-event.sh"), "session", "start", '{"a":1}'],
            capture_output=True, text=True, timeout=30,
            env=self._env(EVENT_ROUTER_URL=f"{self.server.base_url}/events",
                          EVENT_ROUTER_TOKEN="EXAMPLE-emit-token"),
        )
        self.assertEqual(proc.returncode, 0, proc.stderr)
        import time
        deadline = time.monotonic() + 10  # curl runs in the background
        while not self.server.requests and time.monotonic() < deadline:
            time.sleep(0.05)
        self.assertTrue(self.server.requests, "emit-event.sh did not post")
        req = self.server.requests[0]
        self.assertEqual(req["headers"]["authorization"], "Bearer EXAMPLE-emit-token")
        self.assertEqual(req["json"]["category"], "session")

    def test_n8n_poller_push_sends_token(self):
        import importlib.util
        spec = importlib.util.spec_from_file_location("n8n_poller", RUNTIME_DIR / "n8n-health-poller.py")
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
        mod.EVENT_ROUTER_URL = self.server.base_url
        self.server.reply = {"updated": True}
        ok, _ = mod.push_health("wf", {"last_status": "success"}, "EXAMPLE-hmac", "EXAMPLE-poller-token")
        self.assertTrue(ok)
        self.assertEqual(self.server.requests[0]["headers"]["authorization"], "Bearer EXAMPLE-poller-token")


if __name__ == "__main__":
    unittest.main()
