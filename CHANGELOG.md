# Changelog

All notable changes to bulletproof-event-router. The version source is
`app/__init__.py` (`__version__`), reported by `GET /health`. Versions follow semver.

## Unreleased

## 1.5.0 — 2027-01-01 Sign in to the dashboard with a browser

Minor release: a person with a browser can sign in and use the dashboard, and the dashboard page opens again. Header and API access is
unchanged. No dependency change.

### Upgrade

- **By itself, at the first start:** the sign-in form is on. The database does not change and nothing is deleted.
- **From 1.3.0 or older, check the event list first:** since 1.4.0 the router does not start without one, nor when `categories:` is a
  YAML list (`- session`) instead of names with a colon (`session:`). The commands are in
  docs/ADMINISTRATOR.md, "Upgrading from 1.3.0 or older".
- **To do, for a Compose install:** run this in the folder of your `docker-compose.yml` (on macOS, write `shasum -a 256` for
  `sha256sum`). It replaces `docker-compose.yml`, so carry over your own changes to that file, for example another folder mounted at
  `/config`. The data volume and `.env` stay.

  ```bash
  base=https://github.com/BulletproofSoftwareAI/bulletproof-event-router/releases/download/v1.5.0
  curl -fsSLO "$base/bulletproof-event-router-docker-compose.yml"
  curl -fsSLO "$base/SHA256SUMS"
  sha256sum -c --ignore-missing SHA256SUMS &&
    mv bulletproof-event-router-docker-compose.yml docker-compose.yml &&
    docker compose up -d
  ```

- **To do, for an install from source or a self-built image:** `git fetch --tags && git checkout v1.5.0`, then restart the router or
  build the image again.
- **The `docker-compose.yml` in the repository still starts 1.4.0.** The file attached to the release starts 1.5.0.
- **What behaves differently:** a request without a token that asks for HTML still gets 401, now with the sign-in form as its body instead
  of JSON. Every request that sends a token in a header gets the same answer as before, except that `GET /` works. To keep the JSON answer
  and have no browser sign-in, set `BROWSER_SIGNIN=0` in `.env` before you start the new version.
- **If you run several workers:** browser sign-in needs one process, because each keeps its own sign-ins in memory. The image runs one
  worker. If you start more, set `BROWSER_SIGNIN=0`.

### To go back to 1.4.0

Start the `docker-compose.yml` of the **1.5.0** tag, which names the 1.4.0 image (the file in the 1.4.0 tag starts 1.3.0). Nothing in the
database has to be undone. 1.4.0 ignores `BROWSER_SIGNIN`, has no sign-in, and its dashboard page answers 500.

```bash
curl -fsSLO https://raw.githubusercontent.com/BulletproofSoftwareAI/bulletproof-event-router/v1.5.0/docker-compose.yml &&
  docker compose up -d
```

For an install from source: `git checkout v1.4.0`, then restart the router or build the image again.

### Added

- **Sign-in page for the dashboard.** Opened in a browser, `/` now shows a form; enter `EVENT_ROUTER_TOKEN` and the page works, with a
  sign-out button. A session lasts 12 hours at most and ends when the router restarts. Rules and limits: docs/ADMINISTRATOR.md, "Sign-in
  with a browser". `BROWSER_SIGNIN=0` switches it off.

### Changed

- **`docker-compose.yml` starts the 1.4.0 image**; in the 1.4.0 tag it still starts 1.3.0, which accepts every event unchecked when there
  is no event list.
- **Each release attaches a compose file that starts exactly that release**, `bulletproof-event-router-docker-compose.yml`, pinned by
  digest and listed in the checksum file. The `docker-compose.yml` inside a tag names the release before it. See docs/INSTALL.md.

### Fixed

- **The dashboard page opens again.** With the pinned Starlette 1.x, `GET /` answered 500 even with a valid token.
- **A configuration file that cannot be read is named at start, with what to do.** The router already refused to start then, but showed
  only a Python error. No setup that started before is affected.
- **The upgrade to 1.4.0 has full commands** to check the event list before you upgrade from 1.3.0 or older, and to put one in place:
  docs/ADMINISTRATOR.md, "Upgrading from 1.3.0 or older".

## 1.4.0 — 2027-01-01 No start without an event list

Minor release: an installation whose `taxonomy.yaml` is missing or lists no categories no longer starts.
Check the file before you upgrade. No dependency change.

### Changed

- **The router does not start without its event list.** Without a `taxonomy.yaml` that lists
  categories it accepted every event unchecked; now it stops at start and names the file it
  looked for. Before you upgrade, check that `EVENTS_DIR` holds one (`config.example/taxonomy.yaml`
  works as it is). A later reload that finds no categories keeps the list already loaded.
- **New overview picture, briefing and slide deck.** They describe 1.3.0 (before: 1.1.3). The video is still the one for 1.1.3.

## 1.3.0 — 2026-12-19 GET /health speaks health/v1

Minor release: `GET /health` adds the suite's health/v1 fields and answers 503 when the router's
own database cannot be read. The older fields are kept. No dependency change.

### Added
- **`GET /health` speaks health/v1** (bulletproof-marketplace `contracts/health-v1.md`): it now
  adds `contract`, `name`, `status` (`ok`/`degraded`/`down`) and `checks`: `store` (required),
  `taxonomy`, `routes` and `deliveries` (optional). See docs/ADMINISTRATOR.md, "Health".
  The older fields are kept. `tests/test_health_v1.py` covers the contract's conformance list.

### Changed
- **`GET /health` answers 503 when the router's own database cannot be read**, instead of 200
  with `dlq_pending: 0`. The Docker HEALTHCHECK therefore fails in that case. Consumer
  deliveries waiting in the dead-letter queue make the answer `degraded`, still HTTP 200.
- **`status` in `GET /health` now follows health/v1.** Up to 1.2.0 it was always `"ok"` with
  HTTP 200. It is now `"degraded"` (HTTP 200) while deliveries wait in the dead-letter queue, and
  `"down"` with **HTTP 503** when the router's own database cannot be read. A monitor that checks
  `status == "ok"` will alert in those states. Adopting health/v1 needs no v2 of the contract
  (bulletproof-marketplace `contracts/health-v1.md`), and the bulletproofsoftware installer's
  event-router check already treats only `ok` as healthy.

## 1.2.0 — 2026-12-11 events/v1 contract; unencodable input is a 422

### Fixed
- **Unencodable input is a 422, not a 500.** A lone UTF-16 surrogate (JSON `"\ud800"`) in any
  event field, or in a `payload` value or key at any depth, used to crash the routing-log insert
  or the webhook body with HTTP 500 (and, on `POST /events`, could drop the event in the
  background). The same held for non-finite numbers (`NaN`, `Infinity`, `1e400`). `POST /events`
  and `POST /events/sync` now refuse both with a 422 that names the field and the path inside
  `payload`, without echoing the value; `POST /workflows/{name}/health` refuses them with its
  usual 400.
- A 422 that echoes such input (for example a missing `category` next to a bad `payload`) now
  renders; it used to fail as a 500. Every other 422 body is unchanged.
- **Stored rows cannot poison readers.** Database text is read leniently: a row holding invalid
  UTF-8 bytes is returned with U+FFFD instead of failing every `GET /events?after_id=` at that
  row. Valid text reads exactly as before.
- **Integers beyond SQLite's int64 range are refused.** `GET /events?after_id=` above 2^63-1 and
  `GET /dlq?limit=` below -2^63 answered 500; they are now 422. `POST /workflows/{name}/health`
  counts outside int64 answered 500; they are now its usual 400.
- A 422 for input nested too deeply to echo (past Python's recursion limit; the JSON parser
  accepts far deeper documents) answered 500; it is now the 422 without the echoed `input`.
- A bearer token with non-ASCII characters answered 500 before authentication; it is now 401.
- A `POST /workflows/{name}/health` body nested deeply enough to make the JSON parser raise
  `RecursionError` answered 500; it is now its usual 400 (`invalid payload: nested too deeply`).
- **Dead-letter entries cannot poison the retry loop.** A webhook delivery whose stored event
  cannot be encoded as JSON is now a recorded failure (it counts toward the retry budget) instead
  of an exception that left the entry pending and aborted the rest of each retry pass.

### Added
- **events/v1 contract.** `contracts/events-v1.schema.json` (JSON Schema 2020-12) describes the
  event envelope accepted by `POST /events` and `POST /events/sync`, their responses, the body
  delivered to webhook consumers, and the routing-log read API (`GET /events?after_id=`,
  `GET /events`, `GET /events/{event_id}`). It embeds conductor-kernel's `audit-event v1` schema
  unchanged and defines how an audit event travels as `governance.audit_event` with nothing lost.
  `contracts/README.md` documents the fields, the kernel mapping and how the contract evolves.
- `GET /contracts/events/v1` serves the schema file byte for byte (`application/schema+json`, its
  sha256 in `ETag` and `X-Contract-SHA256`), behind the router token.
- `tests/test_events_v1_contract.py` validates real requests and responses against the schema,
  with negative cases, and pins the schema's sha256. Test-only dependency: `jsonschema` (pinned in
  `requirements-dev.txt`).

### Unchanged
- Every existing route answers exactly as before. The router still accepts the lenient inputs the
  contract refuses (listed in `contracts/README.md`).

### Build
- The image also copies `contracts/` (for `GET /contracts/events/v1`).

## 1.1.4 — 2026-11-28 standalone install: routes without n8n, compose quick start

### Changed
- `config.example/routing-rules.yaml` ships its two n8n webhook handlers (`session.end`,
  `agent.complete`) commented out, so a fresh install without n8n routes every event and
  leaves the dead-letter queue empty. Uncomment them once the workflows exist.
- README: a Docker Compose quick start (`.env` with a generated token, `docker compose up`)
  and the shared port-table link.

### Build
- The Dockerfile's base image is pinned by digest:
  `python:3.12-slim@sha256:5b5fe805d367f8f5a359ded6ab2652b7f9a206453ee6ee789c0045ba6ec15016`.

## 1.1.3 — 2026-11-14 CI test step is blocking

No change to the router or the runtime scripts: CI, one test and a link.

### Changed
- **CI fails when a test fails (#3).** The test step in `.github/workflows/ci.yml` no longer
  swallows pytest's exit status, so CI now fails when any test fails or when pytest
  collects nothing. Nothing in the product changes.
- `tests/runtime/test_single_writer_runtime.py`:
  `test_no_runtime_file_names_the_router_db_or_execs_into_the_container` read every entry
  of `runtime/` as text and crashed with `IsADirectoryError` on `runtime/__pycache__`,
  which CI's compile step creates, before checking anything. It now reads every regular
  file under `runtime/` at any depth, leaves out `__pycache__` and `*.pyc`, and fails if
  it finds no sources. The four assertions are unchanged (#3).
- The `ci` job and the CodeQL `gate` job run on the self-hosted runner named by the
  repository variable `BP_RUNNER_LINUX`, and on `ubuntu-latest` when the variable is not
  set. CodeQL `analyze` stays on `ubuntu-latest` (#2).
- CodeQL analysis is skipped while the repository is private, where code scanning is
  unavailable (#1).

### Documentation
- The repository link in SECURITY.md points at the `BulletproofSoftwareAI` organization.

## 1.1.2 — 2026-11-04 release-audit fix round 2

### Documentation
- docs/SBOM.md now matches `requirements.txt` and the resolved runtime set: seven direct
  pins (`starlette` is pinned directly), 17 transitive (`annotated-doc` and
  `typing-inspection` added, `sniffio` removed), 24 in total. It also says the CycloneDX
  JSON lists five test-only components the image does not install.
- docs/INSTALL.md lists `/static/*` with `/health` and `/metrics` as the paths served
  without a token.

## 1.1.1 — 2026-11-04 release-audit fix round

### Fixed
- **Unknown direct actions were silent successes.** A `direct` consumer whose `action`
  is not `log_event` or `broadcast_ws` returned success without logging, so the example
  config's `notify_operator` alerts (governance.violation, security.threat_detected,
  security.lockdown, recovery.escalated) were recorded `ok` and reached nobody. It is now
  a logged failure: the consumer is recorded `fail:`, the event goes to the DLQ and the
  route result is `all_failed` when nothing else succeeded.
- **Conductor `action:` overwrote counters.** A conductor consumer with an `action`
  (e.g. `increment_counter`) assigned the whole event to `field`, replacing the counter.
  The only state operation is "assign the event to `field`" (no `action`, or
  `action: set`); any other action now fails without writing the file.
- **Exhausted DLQ entries could never be replayed.** `POST /dlq/{id}/replay` and bulk
  `POST /dlq/replay` refused every `exhausted` row. A manual replay now re-delivers it;
  the automatic worker still stops at `DLQ_MAX_RETRIES`.
- **Bridge died at startup when the lineage Postgres was down.** The first
  `DATA_PLANE_DSN` connect sat outside the loop's error handling. It now logs, retries
  every cycle, and holds the router cursor while lineage is configured but unreachable.
- **Example config used features the router does not have.** `config.example/routing-rules.yaml`
  now uses only implemented actions and keys: no `notify_operator` / `log_and_alert` /
  `audit_trail` / `log` / `log_and_route`, no conductor `action:`, no `message:` /
  `level:` / `priority:` templates, no webhook `auth_method` / `auth_secret_env`
  (outbound webhooks are unsigned), no unread `global:` knobs or `dead_letter:` schema.
  The `wildcard_routes:` block, which the router never read, is merged into `routes:`.

### Documentation
- SECURITY.md: supported line is `1.1.x`; every route except `/health`, `/metrics` and
  `/static/*` (including `POST /events`) needs the router token; the full secrets list;
  what the database and archives store and for how long; outbound webhooks are unsigned.
- README / OVERVIEW / HOW-TO-USE / ADMINISTRATOR: the dashboard page answers 401 with
  auth on (known gap); `POST /events` answers 202 with the decision or `queued`; DLQ
  retries have no backoff and exhausted entries can be replayed by hand; `url_env`
  overrides `url`; the conductor consumer only assigns the event to `field`; glob rules
  live under `routes:`; prune `--dry-run` does not estimate the size trim; the bridge
  survives a lineage Postgres that is down at start; the n8n health sync is on when a
  local `n8n` container holds a key.
- INSTALL: seven pinned dependencies (adds `starlette`), compose runs the router only,
  native run binds `127.0.0.1`, current test count.
- media/system-overview.md corrected; README notes that the generated deck and video
  predate 1.1.0 and are out of date where they differ from the docs.
- Removed internal planning labels from the dashboard header and example config, and
  deployment-specific wording from a bridge comment and the scan report.

### Removed
- `DLQ_BACKOFF_MS_BASE`: it was read and never used; the DLQ worker retries every
  `DLQ_RETRY_INTERVAL_SECONDS` with no backoff. Setting it has no effect.
- `/healthz` and `/readyz` from the unauthenticated path list; no route ever served them.

## 1.1.0 — 2026-10-29 dogfood port

### Fixed
- **Database corruption / container exit 135.** The retention job and the bridge used
  to open the router's WAL-mode SQLite file from the host while the router container
  wrote it through a Docker Desktop bind mount; SQLite's shared-memory WAL index is not
  reliable across that boundary. The router is now the database's **only** opener:
  - Retention runs inside the router (`app/retention.py`): a built-in scheduler
    (`PRUNE_INTERVAL_SECONDS`, default daily) and an authenticated `POST /admin/prune`
    (`?dry_run=true` to preview; `GET /admin/prune` shows policy and last result).
    Deletes run in short batches and archive rows to `.jsonl.gz` first.
  - Every service connection sets `busy_timeout` (`SQLITE_BUSY_TIMEOUT_MS`, 30 s), so
    ingest waits for a prune batch instead of failing with "database is locked".
  - `runtime/bridge-daemon.py` reads the routing log with `GET /events?after_id=N`
    instead of opening the file (no host read-only open, no `docker exec`).
  - `runtime/prune_event_db.py` / `prune-event-db.sh` are now API clients for
    `POST /admin/prune`; they never open the database.
  - New regression test `tests/test_single_writer_api.py`: a prune runs while four
    writers ingest against a real router process; `PRAGMA integrity_check` must be `ok`
    and no event may be lost.

### Added
- `GET /events?after_id=<id>` — ascending cursor over the routing log.
- `EVENT_ROUTER_ADMIN_TOKEN` — optional separate token for `/admin/*`.
- `SQLITE_JOURNAL_MODE` (default `WAL`), `SQLITE_BUSY_TIMEOUT_MS`,
  `EVENT_DB_RETENTION_DAYS`, `EVENT_DB_MAX_SIZE_MB`, `PRUNE_INTERVAL_SECONDS`,
  `PRUNE_INITIAL_DELAY_SECONDS`, `PRUNE_BATCH_ROWS`, `EVENT_ARCHIVE_DIR`,
  `EVENT_ARCHIVE_RETENTION_DAYS`.
- `GET /health` reports `version`.
- Runtime layer ported from the maintainers' live deployment:
  - bridge: metrics-engine cost backfill over HMAC-signed HTTP
    (`METRICS_ENGINE_BASE_URL`, `METRICS_BACKFILL_HMAC_SECRET`) replacing the direct
    write into the metrics SQLite file; fail-closed Postgres credentials
    (`OBSERVABILITY_BRIDGE_PG_PASSWORD`, passed as a keyword, never in a DSN; exit 78 when a
    DSN is set without one); reused economics connection; capped state file; startup
    notification that waits for the network (`NOTIFY_PROBE_HOST`).
  - `launch-bridge.sh`: collects `EVENT_ROUTER_TOKEN`, HMAC secrets and the Postgres
    password from the environment or `BRIDGE_ENV_FILE`; `BRIDGE_DRY_RUN=1` lists which are
    present (names only).
  - All runtime clients (`hook-dispatch.py`, `emit-event.sh`, `bridge-daemon.py`,
    `n8n-health-poller.py`, `prune_event_db.py`) send the router token
    (`EVENT_ROUTER_TOKEN`, or `EVENT_ROUTER_TOKEN_FILE`). `emit-event.sh` passes it to curl
    on stdin so it never appears in the process list.
- `requirements-dev.txt` (pytest, psycopg2-binary) and the runtime test suite under
  `tests/runtime/`.
- `hook-dispatch.py` warns once on stderr when the router token file is group- or
  world-readable (advisory only: the event is still sent and the hook exits 0; the
  message never contains the token). README, INSTALL.md and ADMINISTRATOR.md now give
  the exact command to create the token file with mode 0600. **Migration:** if you made
  the file with a plain `echo … >`, run `chmod 600` on it.
- Tests: `POST /events` without a token or with a wrong token gets 401 (ingest token
  gets 202); the bridge resolves its state file and token file under
  `CLAUDE_CONFIG_DIR`; the token-file permission warning (and that it never prints the
  token).

### Changed
- Bridge downstreams are now genuinely opt-in: `RUNTIME_SECURITY_URL`, `DATA_PLANE_DSN`
  and `ECONOMICS_DSN` default to blank (off). Previously some had localhost defaults.
- Runtime default paths derive from `CLAUDE_CONFIG_DIR` (default `~/.claude`): bridge state
  `observability/bridge-state.json`, prune log `logs/event-db-prune.log`, workflow registry
  `${EVENTS_DIR:-$CLAUDE_CONFIG_DIR/events}/workflow-registry.yaml`.
- `docker-compose.yml`: database in the named volume `event-router-data` (was a `./data`
  bind mount that host tools could open), explicit `DLQ_PATH` and `EVENT_ARCHIVE_DIR`,
  port published on `127.0.0.1` only.
- Docs: token on every example, single-writer rule, retention, backup procedure.

### Removed
- The bridge's fabricated per-dispatch cost event (`_post_economics_cost`, fixed token
  counts) — it wrote invented spend into the economics table. `ECONOMICS_BASE_URL` and
  `METRICS_SQLITE_PATH` are gone with it.
- The bridge's host-side SQLite reader (`EVENT_ROUTER_DB`).

### Migration (do this before upgrading)
1. **Give every sender the token before the 1.1.0 router (or any build with auth) goes
   live.** The router answers 401 without it and 503 if it has no token configured.
   Senders include your hooks (`hook-dispatch.py`, `emit-event.sh`), the bridge
   (`launch-bridge.sh` reads it from the environment or `BRIDGE_ENV_FILE`), the n8n poller,
   n8n workflows and any service that posts to `/events` or `/workflows/*/health`.
2. **Stop every host-side job that opens the database** (old `prune-event-db.sh`, old
   bridge versions, ad-hoc `sqlite3` sessions). Point schedulers at the new
   `runtime/prune-event-db.sh`, or rely on the built-in scheduler.
3. Bridge state files carry over unchanged (the cursor is the routing-log `id`). If you
   relied on the bridge's built-in Postgres/runtime-security defaults, set
   `DATA_PLANE_DSN`, `ECONOMICS_DSN` and `RUNTIME_SECURITY_URL` explicitly. If you used the
   old default state path, set `BRIDGE_STATE` to it.
4. Compose users moving from a bind mount: stop the router, copy the database into the
   `event-router-data` volume, then start the new version.

## 1.0.0 — 2026-07-27

Initial public layout: FastAPI router, taxonomy validation, glob routing with hot
reload, n8n/state/direct dispatch, SQLite DLQ with replay, delayed dispatch with dedup,
workflow health with HMAC writes, ingest/stream token, runtime layer snapshot.
