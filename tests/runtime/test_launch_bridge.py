"""launch-bridge.sh: secret collection and dry run (names only, never values)."""
from __future__ import annotations

import os
import subprocess
import tempfile
import unittest
from pathlib import Path

from _load import LAUNCHER_PATH

KEYS = ("EVENT_ROUTER_TOKEN", "WORKFLOW_HEALTH_HMAC_SECRET", "METRICS_BACKFILL_HMAC_SECRET",
        "OBSERVABILITY_BRIDGE_PG_PASSWORD")


def _clean_env(**extra: str) -> dict:
    env = {k: v for k, v in os.environ.items()
           if k not in KEYS and k not in ("BRIDGE_ENV_FILE", "BRIDGE_DRY_RUN", "DATA_PLANE_DSN",
                                          "ECONOMICS_DSN", "N8N_API_KEY", "BRIDGE_PYTHON", "BRIDGE")}
    # No docker on PATH: nothing may reach `docker exec`.
    env.update({"PATH": "/usr/bin:/bin", "N8N_CONTAINER": ""})
    env.update(extra)
    return env


def run_dry(env_lines: list[str], **extra: str) -> subprocess.CompletedProcess:
    tmpdir = tempfile.mkdtemp(prefix="obs-bridge-launch-")
    env_path = os.path.join(tmpdir, "env")
    with open(env_path, "w") as fh:
        fh.write("\n".join(env_lines) + "\n")
    # If the dry run ever failed to exit early, exec would hit /usr/bin/false, never a bridge.
    env = _clean_env(BRIDGE_DRY_RUN="1", BRIDGE_ENV_FILE=env_path,
                     BRIDGE_PYTHON="/usr/bin/false", BRIDGE="/dev/null", **extra)
    return subprocess.run(["/bin/bash", str(LAUNCHER_PATH)], env=env,
                          capture_output=True, text=True, timeout=30)


def run_probe(env_lines: list[str], probe_body: str, **extra: str) -> subprocess.CompletedProcess:
    """Run the launcher for real, with the bridge replaced by a shell probe script."""
    tmp = tempfile.mkdtemp(prefix="obs-bridge-export-")
    probe = os.path.join(tmp, "probe.sh")
    Path(probe).write_text(probe_body)
    env_file = os.path.join(tmp, "env")
    Path(env_file).write_text("\n".join(env_lines) + "\n")
    env = _clean_env(BRIDGE_ENV_FILE=env_file, BRIDGE_PYTHON="/bin/sh", BRIDGE=probe, **extra)
    return subprocess.run(["/bin/bash", str(LAUNCHER_PATH)], env=env, capture_output=True,
                          text=True, timeout=30)


class TestLaunchBridgeDryRun(unittest.TestCase):
    def test_lb01_both_present(self):
        proc = run_dry(["WORKFLOW_HEALTH_HMAC_SECRET=dummy-wh-value",
                        "METRICS_BACKFILL_HMAC_SECRET=dummy-mb-value"])
        self.assertEqual(proc.returncode, 0, proc.stderr)
        self.assertIn("present: WORKFLOW_HEALTH_HMAC_SECRET", proc.stdout)
        self.assertIn("present: METRICS_BACKFILL_HMAC_SECRET", proc.stdout)
        # Values are never printed.
        self.assertNotIn("dummy-wh-value", proc.stdout + proc.stderr)
        self.assertNotIn("dummy-mb-value", proc.stdout + proc.stderr)

    def test_lb02_missing_key(self):
        proc = run_dry(["WORKFLOW_HEALTH_HMAC_SECRET=dummy-wh-value"])
        self.assertEqual(proc.returncode, 0, proc.stderr)
        self.assertIn("present: WORKFLOW_HEALTH_HMAC_SECRET", proc.stdout)
        self.assertIn("missing: METRICS_BACKFILL_HMAC_SECRET", proc.stdout)
        self.assertIn("missing: OBSERVABILITY_BRIDGE_PG_PASSWORD", proc.stdout)
        self.assertIn("missing: EVENT_ROUTER_TOKEN", proc.stdout)

    def test_router_token_reported(self):
        proc = run_dry(["EVENT_ROUTER_TOKEN=dummy-router-value"])
        self.assertIn("present: EVENT_ROUTER_TOKEN", proc.stdout)
        self.assertNotIn("dummy-router-value", proc.stdout + proc.stderr)

    def test_empty_value_counts_as_missing(self):
        proc = run_dry(["METRICS_BACKFILL_HMAC_SECRET="])
        self.assertIn("missing: METRICS_BACKFILL_HMAC_SECRET", proc.stdout)

    def test_environment_wins_over_file(self):
        proc = run_dry([], WORKFLOW_HEALTH_HMAC_SECRET="from-env")
        self.assertIn("present: WORKFLOW_HEALTH_HMAC_SECRET", proc.stdout)

    def test_no_env_file_is_fine(self):
        env = _clean_env(BRIDGE_DRY_RUN="1", BRIDGE_PYTHON="/usr/bin/false", BRIDGE="/dev/null")
        proc = subprocess.run(["/bin/bash", str(LAUNCHER_PATH)], env=env, capture_output=True,
                              text=True, timeout=30)
        self.assertEqual(proc.returncode, 0, proc.stderr)
        self.assertIn("missing: EVENT_ROUTER_TOKEN", proc.stdout)

    def test_no_catchup_from_env(self):
        self.assertNotIn("METRICS_BACKFILL_CATCHUP_FROM", LAUNCHER_PATH.read_text())

    def test_read_key_returns_first_match_only(self):
        # A key duplicated in the env file must not yield a two-line value.
        line = next(ln for ln in LAUNCHER_PATH.read_text().splitlines()
                    if ln.startswith("read_key()"))
        tmpdir = tempfile.mkdtemp(prefix="obs-bridge-readkey-")
        env_path = os.path.join(tmpdir, "env")
        with open(env_path, "w") as fh:
            fh.write("DUPLICATED_ENTRY=first-dummy\nOTHER=x\nDUPLICATED_ENTRY=second-dummy\n")
        script = (f'ENV_FILE="{env_path}"\n{line}\n'
                  'v="$(read_key DUPLICATED_ENTRY)"\nprintf "%s" "$v"')
        proc = subprocess.run(["/bin/bash", "-c", script], capture_output=True, text=True,
                              timeout=30, env={"PATH": "/usr/bin:/bin"})
        self.assertEqual(proc.returncode, 0, proc.stderr)
        self.assertEqual(proc.stdout, "first-dummy")


class TestLaunchBridgeExports(unittest.TestCase):
    def test_exports_keys_and_sets_no_dsn(self):
        proc = run_probe(
            ["OBSERVABILITY_BRIDGE_PG_PASSWORD=dummy-pg-value", "EVENT_ROUTER_TOKEN=dummy-router-value"],
            '[ "$OBSERVABILITY_BRIDGE_PG_PASSWORD" = "dummy-pg-value" ] && echo pg-exported\n'
            '[ "$EVENT_ROUTER_TOKEN" = "dummy-router-value" ] && echo token-exported\n'
            '[ -z "${DATA_PLANE_DSN+x}" ] && echo dsn-unset\n'
            '[ -z "${ECONOMICS_DSN+x}" ] && echo eco-unset\n'
            'echo "router=$EVENT_ROUTER_BASE_URL"\n',
        )
        self.assertIn("pg-exported", proc.stdout, proc.stderr)
        self.assertIn("token-exported", proc.stdout, proc.stderr)
        self.assertIn("dsn-unset", proc.stdout, proc.stderr)
        self.assertIn("eco-unset", proc.stdout, proc.stderr)
        self.assertIn("router=http://127.0.0.1:8085", proc.stdout)

    def test_no_hardcoded_home_paths(self):
        src = LAUNCHER_PATH.read_text()
        self.assertNotIn("/Users/", src)
        self.assertNotIn("/home/", src)


if __name__ == "__main__":
    unittest.main()
