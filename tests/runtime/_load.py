"""Test helpers: load runtime/bridge-daemon.py as a module with a controlled environment.

The bridge reads its configuration from the environment at import time, so the
environment is set BEFORE exec_module and restored afterwards. Every load points
BRIDGE_STATE and BRIDGE_LOG_PATH at a fresh temp directory so no test can touch a
real state file or a real bridge log, and CLAUDE_CONFIG_DIR at that directory so no
default path resolves into the operator's home.
"""
from __future__ import annotations

import http.server
import importlib.util
import json
import os
import sys
import tempfile
import threading
from pathlib import Path

HERE = Path(__file__).resolve().parent
REPO_ROOT = HERE.parent.parent
RUNTIME_DIR = REPO_ROOT / "runtime"
BRIDGE_PATH = RUNTIME_DIR / "bridge-daemon.py"
LAUNCHER_PATH = RUNTIME_DIR / "launch-bridge.sh"
PRUNE_CLIENT_PATH = RUNTIME_DIR / "prune_event_db.py"
PRUNE_LAUNCHER_PATH = RUNTIME_DIR / "prune-event-db.sh"
PYTHON = sys.executable

# Env names the loader controls. A value of None means "unset".
_CONTROLLED = (
    "BRIDGE_STATE",
    "BRIDGE_LOG_PATH",
    "CLAUDE_CONFIG_DIR",
    "EVENTS_DIR",
    "EVENT_ROUTER_BASE_URL",
    "EVENT_ROUTER_TOKEN",
    "EVENT_ROUTER_TOKEN_FILE",
    "RUNTIME_SECURITY_URL",
    "METRICS_ENGINE_BASE_URL",
    "METRICS_BACKFILL_HMAC_SECRET",
    "METRICS_BACKFILL_ENABLED",
    "OBSERVABILITY_BRIDGE_PG_PASSWORD",
    "DATA_PLANE_DSN",
    "ECONOMICS_DSN",
    "NOTIFY_SCRIPT",
    "NOTIFY_PROBE_HOST",
    "N8N_API_KEY",
    "WORKFLOW_HEALTH_HMAC_SECRET",
    "WORKFLOW_REGISTRY_PATH",
)


def load_bridge(**env: str | None):
    """Import bridge-daemon.py under the name ``bridge_daemon`` with ``env`` applied."""
    tmpdir = tempfile.mkdtemp(prefix="obs-bridge-test-")
    wanted: dict[str, str | None] = {name: None for name in _CONTROLLED}
    wanted["BRIDGE_STATE"] = os.path.join(tmpdir, "bridge-state.json")
    wanted["BRIDGE_LOG_PATH"] = os.path.join(tmpdir, "bridge.log")
    wanted["CLAUDE_CONFIG_DIR"] = tmpdir
    wanted.update(env)

    saved = {name: os.environ.get(name) for name in wanted}
    try:
        for name, value in wanted.items():
            if value is None:
                os.environ.pop(name, None)
            else:
                os.environ[name] = value
        spec = importlib.util.spec_from_file_location("bridge_daemon", BRIDGE_PATH)
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
    finally:
        for name, value in saved.items():
            if value is None:
                os.environ.pop(name, None)
            else:
                os.environ[name] = value
    module._test_tmpdir = tmpdir
    return module


class CaptureServer:
    """Local HTTP server on an ephemeral port that records every request it receives.

    ``status`` and ``reply`` can be changed between requests. ``reply`` may be a
    dict or a callable taking the parsed request (a dict with method, path, query,
    headers, json) and returning a dict.
    """

    def __init__(self) -> None:
        self.requests: list[dict] = []
        self.status = 200
        self.reply: dict | object = {"updated": 0, "updated_event_ids": []}
        outer = self

        class Handler(http.server.BaseHTTPRequestHandler):
            def _handle(self, method: str) -> None:
                length = int(self.headers.get("Content-Length") or 0)
                raw = self.rfile.read(length) if length else b""
                try:
                    parsed = json.loads(raw) if raw else None
                except ValueError:
                    parsed = None
                path, _, query = self.path.partition("?")
                record = {
                    "method": method,
                    "path": path,
                    "query": query,
                    "headers": {k.lower(): v for k, v in self.headers.items()},
                    "raw": raw,
                    "json": parsed,
                }
                outer.requests.append(record)
                reply = outer.reply(record) if callable(outer.reply) else outer.reply
                out = json.dumps(reply).encode()
                self.send_response(outer.status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(out)))
                self.end_headers()
                self.wfile.write(out)

            def do_POST(self):  # noqa: N802 (stdlib naming)
                self._handle("POST")

            def do_GET(self):  # noqa: N802
                self._handle("GET")

            def log_message(self, *args):  # silence stderr noise
                return

        self._server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.base_url = f"http://127.0.0.1:{self._server.server_address[1]}"
        self._thread = threading.Thread(target=self._server.serve_forever, daemon=True)

    def __enter__(self) -> "CaptureServer":
        self._thread.start()
        return self

    def __exit__(self, *exc) -> None:
        self._server.shutdown()
        self._server.server_close()
