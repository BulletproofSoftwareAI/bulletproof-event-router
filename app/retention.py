"""Retention for the router's SQLite database, run INSIDE the service process.

Single-writer rule
------------------
The router's database (``DLQ_PATH``) has exactly one writer: this service. Nothing
outside the service process may open the file -- not a host cron job, not a
"read-only" poller, not ``docker exec ... python3`` into the container. Pruning
used to be a host script that ran DELETE + VACUUM against the same WAL-mode file the
container was writing through a Docker Desktop bind mount. SQLite's WAL index is a
shared-memory mapping (``-shm``) whose locking is not reliable across that file-share
boundary; the result was a corrupted database (twice) and the container dying with
exit 135 (SIGBUS on the mapped ``-shm``). A ``mode=ro`` opener is not harmless either:
it still maps the ``-shm`` file and participates in the WAL protocol.

So retention now runs here, on the service's own connections, and is reached from
outside only through the authenticated ``POST /admin/prune`` endpoint or the internal
scheduler (``PRUNE_INTERVAL_SECONDS``). Inside one process SQLite coordinates every
connection itself, and ``busy_timeout`` makes ingest wait for a prune batch instead
of failing.

What a run does, in order (same policy as the former host script):
  1. archive + delete rows older than ``retention_days`` from routing_log, dlq and
     delayed_dispatch, in short batches so ingest is never locked out for long
  2. WAL checkpoint + VACUUM (+ checkpoint again, see ``_vacuum``)
  3. if the database is still over ``max_db_size_mb``, archive + delete the oldest
     routing_log rows until it is under 90 % of the cap, then VACUUM again
  4. drop archive files older than the archive retention

workflow_health is a keyed state table (one row per workflow) and is never pruned.
"""

from __future__ import annotations

import gzip
import json
import sqlite3
import threading
import time
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable

DEFAULT_RETENTION_DAYS = 30
DEFAULT_MAX_DB_SIZE_MB = 100
DEFAULT_ARCHIVE_RETENTION_DAYS = 90
DEFAULT_BATCH_ROWS = 5000

# Trim to this fraction of the cap so a size-trim run buys real headroom instead of
# landing exactly on the limit and re-firing on the next run.
SIZE_TRIM_TARGET_RATIO = 0.90
MAX_TRIM_ITERATIONS = 5

# table -> column holding the row's creation time (ISO-8601, UTC, 'T'-separated).
# The table names are a fixed literal map; they are never taken from a request.
TIME_COLUMNS: dict[str, str] = {
    "routing_log": "timestamp",
    "dlq": "first_failure_timestamp",
    "delayed_dispatch": "created_at",
}

# One prune at a time per process. A second request while one runs gets PruneBusy.
_PRUNE_LOCK = threading.Lock()


class PruneBusy(RuntimeError):
    """Raised when a prune is already running in this process."""


@dataclass(frozen=True)
class PrunePolicy:
    retention_days: int
    max_db_size_mb: int
    source: str

    def as_dict(self) -> dict[str, Any]:
        return {"retention_days": self.retention_days, "max_db_size_mb": self.max_db_size_mb,
                "source": self.source}


def _positive_int(value: Any) -> int | None:
    if isinstance(value, bool):
        return None
    if isinstance(value, int) and value > 0:
        return value
    if isinstance(value, str) and value.strip().isdigit() and int(value) > 0:
        return int(value)
    return None


def policy_from_config(routes: dict | None, env_retention: str | None = None,
                       env_max_mb: str | None = None) -> PrunePolicy:
    """Resolve the retention policy.

    routing-rules.yaml stays the source of truth when it declares the values
    (``dead_letter.retention_days`` or ``global.dead_letter_retention_days``, and
    ``dead_letter.max_db_size_mb``). Otherwise ``EVENT_DB_RETENTION_DAYS`` /
    ``EVENT_DB_MAX_SIZE_MB``, otherwise 30 days / 100 MB.
    """
    routes = routes if isinstance(routes, dict) else {}
    dead_letter = routes.get("dead_letter") if isinstance(routes.get("dead_letter"), dict) else {}
    glob = routes.get("global") if isinstance(routes.get("global"), dict) else {}

    sources: list[str] = []
    retention = _positive_int(dead_letter.get("retention_days"))
    if retention is None:
        retention = _positive_int(glob.get("dead_letter_retention_days"))
    if retention is not None:
        sources.append("retention=routing-rules.yaml")
    else:
        retention = _positive_int(env_retention)
        if retention is not None:
            sources.append("retention=env")
        else:
            retention = DEFAULT_RETENTION_DAYS
            sources.append("retention=default")

    max_mb = _positive_int(dead_letter.get("max_db_size_mb"))
    if max_mb is not None:
        sources.append("size=routing-rules.yaml")
    else:
        max_mb = _positive_int(env_max_mb)
        if max_mb is not None:
            sources.append("size=env")
        else:
            max_mb = DEFAULT_MAX_DB_SIZE_MB
            sources.append("size=default")

    return PrunePolicy(retention, max_mb, ",".join(sources))


def cutoff_iso(days: int, now: datetime | None = None) -> str:
    """Cutoff in the SAME shape the router writes ('T' separator, UTC).

    Stored values look like 2026-08-28T21:13:58.955221+00:00. sqlite's
    datetime('now') uses a SPACE separator, and 'T' (0x54) sorts above ' ' (0x20),
    so comparing against it gets rows on the cutoff date wrong. Building the cutoff
    with a 'T' keeps the string comparison honest.
    """
    now = now or datetime.now(timezone.utc)
    return (now - timedelta(days=days)).strftime("%Y-%m-%dT%H:%M:%S")


def db_size_bytes(db_path: Path) -> int:
    """Main DB plus its WAL -- the WAL is real on-disk footprint until checkpoint."""
    total = 0
    for suffix in ("", "-wal"):
        p = Path(str(db_path) + suffix)
        if p.exists():
            total += p.stat().st_size
    return total


def _mib(n: int) -> str:
    return f"{n / (1024 * 1024):.1f} MB"


def _archive(rows: list[dict[str, Any]], archive_dir: Path | None, table: str, stamp: str) -> None:
    if not rows or archive_dir is None:
        return
    archive_dir.mkdir(parents=True, exist_ok=True)
    path = archive_dir / f"{table}-{stamp}.jsonl.gz"
    with gzip.open(path, "at", encoding="utf-8") as fh:
        for row in rows:
            fh.write(json.dumps(row, ensure_ascii=False, default=str) + "\n")


def _delete_batch(conn: sqlite3.Connection, table: str, where: str, params: tuple, order: str,
                  limit: int, archive_dir: Path | None, stamp: str) -> int:
    """Archive + delete at most ``limit`` rows in ONE short write transaction.

    BEGIN IMMEDIATE takes the write lock up front (waiting up to busy_timeout), so
    the SELECT and the DELETE see the same rows and the lock is held only for one
    batch. An archive failure rolls the batch back: nothing is deleted unarchived.
    """
    conn.execute("BEGIN IMMEDIATE")
    try:
        rows = conn.execute(
            f"SELECT rowid AS _prune_rowid, * FROM {table} WHERE {where} ORDER BY {order} LIMIT ?",  # noqa: S608
            (*params, limit),
        ).fetchall()
        if not rows:
            conn.execute("COMMIT")
            return 0
        payload = []
        for r in rows:
            d = dict(r)
            d.pop("_prune_rowid", None)
            payload.append(d)
        _archive(payload, archive_dir, table, stamp)
        conn.executemany(f"DELETE FROM {table} WHERE rowid = ?",  # noqa: S608
                         [(r["_prune_rowid"],) for r in rows])
        conn.execute("COMMIT")
        return len(rows)
    except BaseException:
        if conn.in_transaction:
            conn.execute("ROLLBACK")
        raise


def _vacuum(conn: sqlite3.Connection) -> None:
    """Compact the DB and settle the WAL so a size reading afterwards is honest.

    The trailing checkpoint is NOT optional: VACUUM writes the whole rewritten
    database through the WAL, so right after it the -wal file is about as large as
    the DB. Measuring main+WAL in that window reports nearly double the true size,
    which once made a size trim delete rows still inside the retention window.
    """
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchall()
    conn.execute("VACUUM")
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchall()


def prune_archives(archive_dir: Path | None, days: int, dry_run: bool) -> int:
    """Delete archive files older than ``days``. Archives must not grow unbounded either."""
    if archive_dir is None or not archive_dir.is_dir():
        return 0
    horizon = time.time() - days * 86400
    removed = 0
    for path in archive_dir.glob("*.jsonl.gz"):
        if path.stat().st_mtime < horizon:
            if not dry_run:
                path.unlink()
            removed += 1
    return removed


def run_prune(
    connect: Callable[[], sqlite3.Connection],
    db_path: Path,
    policy: PrunePolicy,
    *,
    archive_dir: Path | None,
    archive_retention_days: int = DEFAULT_ARCHIVE_RETENTION_DAYS,
    dry_run: bool = False,
    batch_rows: int = DEFAULT_BATCH_ROWS,
    vacuum: bool = True,
    now: datetime | None = None,
) -> dict[str, Any]:
    """Enforce the retention policy. Returns a JSON-serialisable summary.

    ``connect`` must return a connection from the service's own connection factory
    (same journal mode and busy_timeout as every other service connection).
    Raises PruneBusy when another prune is already running in this process.
    """
    if not _PRUNE_LOCK.acquire(blocking=False):
        raise PruneBusy("a prune is already running")
    started = time.monotonic()
    try:
        batch_rows = max(1, int(batch_rows))
        cutoff = cutoff_iso(policy.retention_days, now)
        stamp = (now or datetime.now(timezone.utc)).strftime("%Y%m%d")
        cap_bytes = policy.max_db_size_mb * 1024 * 1024
        size_before = db_size_bytes(db_path)
        deleted: dict[str, int] = {}
        trimmed = 0
        passes = 0

        conn = connect()
        conn.isolation_level = None  # explicit BEGIN/COMMIT; VACUUM cannot run inside a transaction
        try:
            # 1. retention
            for table, col in TIME_COLUMNS.items():
                if dry_run:
                    deleted[table] = conn.execute(
                        f"SELECT count(*) FROM {table} WHERE {col} < ?", (cutoff,)  # noqa: S608
                    ).fetchone()[0]
                    continue
                total = 0
                while True:
                    n = _delete_batch(conn, table, f"{col} < ?", (cutoff,), "rowid", batch_rows,
                                      archive_dir, stamp)
                    total += n
                    if n < batch_rows:
                        break
                deleted[table] = total

            # 2. compact
            if not dry_run and vacuum:
                _vacuum(conn)

            # 3. size cap (routing_log is the only table that grows with traffic)
            if not dry_run:
                target = int(cap_bytes * SIZE_TRIM_TARGET_RATIO)
                for passes in range(1, MAX_TRIM_ITERATIONS + 1):
                    size = db_size_bytes(db_path)
                    if size <= cap_bytes:
                        passes -= 1
                        break
                    remaining = conn.execute("SELECT count(*) FROM routing_log").fetchone()[0]
                    if remaining == 0:
                        break
                    bytes_per_row = max(size / remaining, 1.0)
                    want = min(remaining, max(1, int((size - target) / bytes_per_row)))
                    while want > 0:
                        n = _delete_batch(conn, "routing_log", "1=1", (), "timestamp ASC, rowid ASC",
                                          min(batch_rows, want), archive_dir, stamp)
                        if n == 0:
                            break
                        trimmed += n
                        want -= n
                    _vacuum(conn)
        finally:
            conn.close()

        archives_removed = prune_archives(archive_dir, archive_retention_days, dry_run)
        size_after = db_size_bytes(db_path)
        over_cap = (not dry_run) and size_after > cap_bytes
        mode = "DRY-RUN " if dry_run else ""
        detail = ", ".join(f"{t}={n}" for t, n in deleted.items())
        summary = (
            f"{mode}policy={policy.retention_days}d/{policy.max_db_size_mb}MB from {policy.source}; "
            f"cutoff={cutoff}; retention-deleted {sum(deleted.values())} ({detail}); "
            f"size-trimmed {trimmed} rows in {passes} pass(es); "
            f"archives-removed {archives_removed}; "
            f"db {_mib(size_before)} -> {_mib(size_after)}"
        )
        return {
            "dry_run": dry_run,
            "policy": policy.as_dict(),
            "cutoff": cutoff,
            "deleted": deleted,
            "size_trimmed": trimmed,
            "size_trim_passes": passes,
            "archives_removed": archives_removed,
            "size_before_bytes": size_before,
            "size_after_bytes": size_after,
            "over_cap": over_cap,
            "summary": summary,
            "duration_ms": round((time.monotonic() - started) * 1000, 1),
            "finished_at": datetime.now(timezone.utc).isoformat(),
        }
    finally:
        _PRUNE_LOCK.release()
