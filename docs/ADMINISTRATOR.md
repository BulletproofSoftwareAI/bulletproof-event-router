# Administrator guide — bulletproof-event-router

Operational reference for running, securing, and integrating the event router.

## The single-writer rule (read this first)

The router keeps everything durable in one SQLite file (`DLQ_PATH`). **The router
process is the only thing that may open that file.** Not a host cron job, not a
"read-only" poller, not `docker exec … python3` into the container, not the `sqlite3`
CLI against the bind mount.

Why: up to 1.0 the retention job ran on the host and executed `DELETE` + `VACUUM`
against the same WAL-mode database the container was writing through a Docker Desktop
bind mount. SQLite's WAL index is a shared-memory mapping (`-shm`) whose locking does
not hold across that file-share boundary. The database was corrupted twice and the
container died with **exit 135** (SIGBUS on the mapped `-shm`). A read-only opener is
not safe either: it still maps `-shm` and takes part in the WAL protocol.

Since 1.1.0 everything that used to open the file goes through the API instead:

| Need | Use |
|------|-----|
| Read the routing log incrementally | `GET /events?after_id=<last id>&limit=500` (ascending ids) |
| Enforce retention / size cap | built-in scheduler (`PRUNE_INTERVAL_SECONDS`) or `POST /admin/prune` |
| See the retention policy and last result | `GET /admin/prune` |
| Update workflow health | `POST /workflows/{name}/health` (HMAC) |
| Back up | stop the router, then copy the file (see [Persistence & backup](#persistence--backup)) |

The compose file keeps the database in a **named volume** so host tools cannot reach
it by accident. Inside the router, all connections share one process; `busy_timeout`
(`SQLITE_BUSY_TIMEOUT_MS`) makes ingest wait for a prune batch instead of failing, and
the prune deletes in short batches (`PRUNE_BATCH_ROWS`) so ingest is never blocked for
long. `tests/test_single_writer_api.py` runs a prune while four writers ingest and
checks `PRAGMA integrity_check` = `ok` with no event lost.

## Environment variables

### Core service (`app/main.py`)

| Var | Default | Purpose |
|-----|---------|---------|
| `EVENT_ROUTER_TOKEN` | (unset) | **Required.** Bearer token (`Authorization: Bearer …` or `X-Router-Token`) for every route except `/health`, `/metrics` and `/static/*`. Unset = the router answers **503** to everything else (fail closed). |
| `EVENT_ROUTER_ADMIN_TOKEN` | (unset) | Optional. When set, `/admin/*` accepts **only** this token, so a sender holding just the ingest token cannot prune. When unset, `/admin/*` accepts `EVENT_ROUTER_TOKEN`. |
| `BROWSER_SIGNIN` | `1` | `0` switches the [browser sign-in](#sign-in-with-a-browser) off. |
| `EVENTS_DIR` | `~/.claude/events` | Directory holding `taxonomy.yaml`, `routing-rules.yaml`, `workflow-registry.yaml`. |
| `DLQ_PATH` | `$EVENTS_DIR/dead-letter-queue.sqlite` | SQLite file for the DLQ, routing log, workflow health, and delayed-dispatch tables. Only the router opens it. |
| `N8N_BASE_URL` | `http://localhost:5678` | Base URL used to build webhook targets from the registry (`${N8N_BASE_URL}/webhook/<target>`). |
| `WEBHOOK_TIMEOUT_SECONDS` | `10` | Per-webhook HTTP timeout. |
| `ROUTING_RELOAD_SECONDS` | `30` | Config mtime poll interval (hot reload). |
| `DLQ_RETENTION_DAYS` | `30` | Age after which DLQ entries are purged by the retry worker. |
| `DLQ_MAX_RETRIES` | `3` | Retry budget per DLQ entry before `exhausted`. |
| `DLQ_RETRY_INTERVAL_SECONDS` | `60` | DLQ retry-worker cadence. Every entry under the retry budget is retried each interval; there is no backoff. |
| `DELAYED_DISPATCH_POLL_SECONDS` | `30` | Delayed-dispatch worker cadence. |
| `CONDUCTOR_STATE_DIR` | (unset) | Fallback directory for `conductor` consumers that don't set `target_directory`. |
| `WORKFLOW_HEALTH_HMAC_SECRET` | (unset) | HMAC-SHA256 secret for `POST /workflows/{name}/health`. **Unset disables the endpoint** (returns 503). |
| `SQLITE_BUSY_TIMEOUT_MS` | `30000` | How long a writer waits for a concurrent in-process writer before failing. |
| `SQLITE_JOURNAL_MODE` | `WAL` | `WAL`, `DELETE`, `TRUNCATE` or `PERSIST`. With the single-writer rule WAL is safe; `DELETE` avoids the `-shm` mapping entirely if you must keep the file on a network/VM file share. |

### Retention (runs inside the router — `app/retention.py`)

| Var | Default | Purpose |
|-----|---------|---------|
| `EVENT_DB_RETENTION_DAYS` | `30` | Fallback retention for `routing_log`, `dlq`, `delayed_dispatch`. `routing-rules.yaml` `dead_letter.retention_days` (or `global.dead_letter_retention_days`) wins when declared. |
| `EVENT_DB_MAX_SIZE_MB` | `100` | Fallback size cap (DB + WAL). `routing-rules.yaml` `dead_letter.max_db_size_mb` wins when declared. Over the cap, the oldest `routing_log` rows are archived and deleted until the DB is under 90 % of the cap. |
| `PRUNE_INTERVAL_SECONDS` | `86400` | Built-in scheduler period. `0` disables it (the endpoint still works). |
| `PRUNE_INITIAL_DELAY_SECONDS` | `600` | Delay before the first scheduled prune after start. |
| `PRUNE_BATCH_ROWS` | `5000` | Rows per delete transaction. |
| `EVENT_ARCHIVE_DIR` | `<dir of DLQ_PATH>/archives` | Pruned rows are archived as `<table>-<YYYYMMDD>.jsonl.gz` before deletion. |
| `EVENT_ARCHIVE_RETENTION_DAYS` | `90` | Archive files older than this are removed by the prune. |

`workflow_health` is a keyed state table (one row per workflow) and is never pruned.

### Runtime clients (`runtime/`) — all optional

Every runtime client sends `EVENT_ROUTER_TOKEN` (or reads it from the file named by
`EVENT_ROUTER_TOKEN_FILE`). Default paths derive from `CLAUDE_CONFIG_DIR`
(default `~/.claude`). The full annotated list is in [`.env.example`](../.env.example).

| Var | Effect if unset |
|-----|-----------------|
| `EVENT_ROUTER_TOKEN` / `EVENT_ROUTER_TOKEN_FILE` | Requests are rejected by the router (401 / 503). |
| `RUNTIME_SECURITY_URL` | No runtime-security session/behaviour mirror. |
| `DATA_PLANE_DSN` | No Postgres lineage mirror (no `psycopg2` connection is opened). |
| `ECONOMICS_DSN` | No agent-economics live cost rate and no metrics-engine cost backfill. |
| `OBSERVABILITY_BRIDGE_PG_PASSWORD` | Required when either DSN is set; the bridge exits **78** without it. |
| `METRICS_BACKFILL_HMAC_SECRET` | No metrics-engine cost backfill (logged once). |
| `N8N_API_KEY` | No n8n workflow-health sync. |
| `WORKFLOW_HEALTH_HMAC_SECRET` | Health POSTs are skipped (logged). |
| `NOTIFY_SCRIPT` | No heartbeat notifications. Must resolve to an **executable file** (validated via `shutil.which`). |
| `NOTIFY_PROBE_HOST` | Startup notification is sent immediately instead of after the network is up. |

## Security & trust model

**Every route except `/health`, `/metrics` and `/static/*` requires `EVENT_ROUTER_TOKEN`.** The token is
compared in constant time; the WebSocket stream checks it during the handshake
(header, bearer, or `?token=`). Without a configured token the router refuses all
non-health traffic with 503 rather than running open.

### Sign-in with a browser

Open `http://localhost:8085/` and the service shows a form. Enter the value of `EVENT_ROUTER_TOKEN`. The browser then
holds a session cookie, and a **Sign out** button appears on the page. Scripts keep sending the
token in a header; nothing changes for them.

What holds for a session:

- It opens what its token opens, for 12 hours at most. It ends at sign-out, when the token
  changes and when the service restarts (sessions are kept in memory; run one worker process).
  At most 200 sessions exist; the oldest goes first.
- The cookie `bp_event_router_session` is `HttpOnly` and `SameSite=Lax`, and `Secure` when the page is served over
  HTTPS. It holds a random value, not the token.
- A `POST`, `PUT`, `PATCH` or `DELETE` with the cookie needs proof that a page of this service sent
  it (`Sec-Fetch-Site: same-origin`, or an `Origin` equal to `Host`). Otherwise the answer is 403.
- Five wrong tokens from one address within five minutes: the form answers 429 until the time is
  up, also for the right token.
- The live stream `/ws` accepts the cookie only from the router's own page, and closes at most five
  seconds after the session ends.
- When `EVENT_ROUTER_ADMIN_TOKEN` is set, a session does not open `/admin/*`. Send that token in a header.

`BROWSER_SIGNIN=0` switches the form and the cookie off. They are also off inside the
bulletproofsoftware suite (it sets `BP_SERVICE`), which has its own sign-in.

What this does not cover:

- There is one shared token, so there are no personal accounts and no record of who signed in.
- Over plain HTTP the token and the cookie can be read on the network. Use HTTPS for anything but
  loopback. A proxy should pass `Host` on unchanged and set `X-Forwarded-Proto`.
- Wrong tokens in a **header** are not limited. Use a long random token.
- Behind a proxy, and usually in Docker, all people arrive from one address, so they share the limit
  on wrong tokens.
- The limit uses the address that uvicorn reports. Where uvicorn trusts `X-Forwarded-For` (by default
  from loopback; see `--forwarded-allow-ips`), a sender there can name a new address for each try and
  so avoid the limit. It remembers 1024 addresses; then the oldest goes.
- A browser sends cookies to every port of a host name. Another service on the same host name
  can receive this cookie.
- The API pages `/docs` and `/redoc` load a script from a public CDN without an integrity check. Opened
  while you are signed in, that script can do what your session can.
- `/ws?token=` still works for scripts. A token in an address can end up in access logs; prefer a header.

Consequences to keep in mind:

- **Every sender needs the token.** Hooks (`hook-dispatch.py`, `emit-event.sh`), the
  bridge, the n8n poller, and any service or workflow that posts to `/events` must be
  given it before they are pointed at a router with auth. Keep token files at mode
  0600 (see [`hook-dispatch.py`](#hook-dispatchpy) for the exact install command).
- **Keep `:8085` on loopback or a private network** anyway. The compose file binds
  `127.0.0.1`. A token holder can emit events and (via routing rules) trigger
  webhooks / state writes.
- **Use a separate admin token** (`EVENT_ROUTER_ADMIN_TOKEN`) when senders are less
  trusted than operators: pruning deletes data.
- **Payloads are business data.** The example marks `cost.recorded` as `direct`/
  `log_event` only — a webhook handler would persist the full payload
  (cost, project_id, agent_id) into the DLQ on failure. Review data sensitivity before
  adding webhook handlers to sensitive categories.
- **The dashboard renders payloads** client-side with `textContent`, so payload text is
  never interpreted as HTML. The Jinja2 template receives no payload data.
- **Outbound webhooks are unsigned.** The router POSTs the event JSON with no signature
  header; a receiver that needs authenticity must sit on a trusted network or add its
  own check.

### Workflow-health write endpoint

`POST /workflows/{name}/health` needs the router token **and** an HMAC signature:

1. `WORKFLOW_HEALTH_HMAC_SECRET` set on the server (else `503`).
2. Header `X-Workflow-Health-Signature: sha256=<hex>` (or bare `<hex>`), where
   `<hex> = HMAC_SHA256(secret, raw_request_body)`. Verified in **constant time**
   (`hmac.compare_digest`).
3. `name` must already exist in `workflow-registry.yaml` (guards against typos).

The `runtime/n8n-health-poller.py` and `runtime/bridge-daemon.py` both implement this
signing. Example from the poller:

```python
sig = hmac.new(secret.encode(), body, hashlib.sha256).hexdigest()
headers = {"X-Workflow-Health-Signature": f"sha256={sig}", "Authorization": f"Bearer {token}"}
```

### Container hardening

The image runs as non-root `appuser` (uid 10001); writable paths (`/events`,
`/app/data`) are pre-created and `chown`ed to that user. A `/health` HEALTHCHECK ships
in the Dockerfile and compose file.

### Health (`GET /health`, health/v1)

`GET /health` is public and speaks the suite's
[health/v1](https://github.com/BulletproofSoftwareAI/bulletproof-marketplace/blob/main/contracts/health-v1.md)
contract: `contract`, `name` (`event-router`), `version`, `status` (`ok`, `degraded` or
`down`) and one entry in `checks` per dependency. HTTP 200 while `ok` or `degraded`, 503 when
`down`; `Cache-Control: no-store`.

| Check | Kind | Status |
|---|---|---|
| `store` | required | `ok` when the routing log and dead-letter queue can be read; `down` (503) with the error class when they cannot |
| `taxonomy` | optional | `ok` with the category count; the router does not start without one |
| `routes` | optional | `ok` with the rule count; `off` when none is loaded |
| `deliveries` | optional | `ok` when no consumer delivery waits in the dead-letter queue; `degraded` with the count when some do |

The older fields (`uptime_seconds`, `taxonomy_loaded`, `routes_loaded`, `registry_loaded`,
`events_received_total`, `dlq_pending`) are still in the answer. The Docker HEALTHCHECK fails
only when the router is `down`.

## The runtime layer — operating the producers

All `runtime/` scripts are optional. Overview in [OVERVIEW.md](OVERVIEW.md#the-runtime-layer);
operational notes below. **None of them opens the router database.**

### `hook-dispatch.py`

Reads a Claude Code hook payload from stdin and POSTs a derived event (with the router
token). It maps hooks to taxonomy events: `SessionStart → session.start`,
`Stop`/`SessionEnd → session.end`, `UserPromptSubmit → session.user_prompt`,
`PreToolUse → agent.dispatch`, `PostToolUse → agent.complete|fail`,
`Notification → session.notification`. It also optionally marks the session active in
agent-economics (only if `ECONOMICS_EVENTS_URL` and an `ECONOMICS_TOKEN_PATH` token
file are set). Fire-and-forget, always exits 0 — it can never block Claude Code.

**Token file (install step).** Hooks may run with a scrubbed environment, so the hook
reads the token from `EVENT_ROUTER_TOKEN_FILE`, default
`${CLAUDE_CONFIG_DIR:-$HOME/.claude}/state/event-router-token`. Create it mode 0600
before the token goes in, in a shell where `EVENT_ROUTER_TOKEN` is exported:

```bash
CFG="${CLAUDE_CONFIG_DIR:-$HOME/.claude}"
mkdir -p "$CFG/state"
install -m 600 /dev/null "$CFG/state/event-router-token"
printf '%s\n' "$EVENT_ROUTER_TOKEN" > "$CFG/state/event-router-token"
ls -l "$CFG/state/event-router-token"    # → -rw------- (owner read/write only)
```

A default umask (022) would leave a plain `echo … > file` at 0644, readable by every
local account. When the file it reads is group- or world-readable, `hook-dispatch.py`
writes **one** line to stderr per run (`… is readable by group or others (mode 0644);
restrict it with: chmod 600 <file>`) and carries on: it still sends the event and still
exits 0. The warning names the path and mode, never the token. Fix an existing file with
`chmod 600 "${CLAUDE_CONFIG_DIR:-$HOME/.claude}/state/event-router-token"`.

### `emit-event.sh`

`emit-event.sh <category> <type> <payload-json> [correlation_id]`. Fire-and-forget; the
token is handed to `curl` on stdin, so it never shows in the process list.

### `bridge-daemon.py`

A continuous loop (`BRIDGE_POLL_SEC`, default 5 s) that reads new routing-log rows with
`GET /events?after_id=<cursor>` and mirrors them downstream, plus syncs n8n workflow
health back into the router. It is **idempotent** (resumes from the cursor in
`BRIDGE_STATE`; the cursor is the routing-log `id`, so state files from earlier
versions carry over) and **fails soft** — a dead downstream or an unreachable router
is logged and retried next cycle, never fatal. That includes a lineage Postgres
(`DATA_PLANE_DSN`) that is down when the bridge starts: it retries the connection each
cycle and holds the cursor until it is back, so no event is mirrored without lineage. Requires `psycopg2` **only** when
`DATA_PLANE_DSN`/`ECONOMICS_DSN` are set. Launch it via `launch-bridge.sh`, which
collects the router token, HMAC secrets and Postgres password from the environment or
`BRIDGE_ENV_FILE`, and the n8n API key from a local `n8n` container if not set.
`BRIDGE_DRY_RUN=1 launch-bridge.sh` lists which secrets are present (names only).

### `prune_event_db.py` / `prune-event-db.sh`

An API client for `POST /admin/prune`, for when you want retention at a fixed time from
your own scheduler (launchd, cron, systemd) and its result in that scheduler's logs.
Uses `EVENT_ROUTER_ADMIN_TOKEN` if set, else `EVENT_ROUTER_TOKEN`. Appends the summary
to `EVENT_PRUNE_LOG` (default `${CLAUDE_CONFIG_DIR:-~/.claude}/logs/event-db-prune.log`).
Exit codes: `0` ok, `1` still over the size cap, `2` router unreachable/unauthorised/busy.
`--dry-run` reports the age-based deletions that would happen; it does not estimate the
size-cap trim.

### `n8n-health-poller.py`

A standalone "observe from outside" poller: reads n8n execution history over its REST
API, aggregates 24h health per registry workflow, and pushes each result to the
router's HMAC endpoint. Exit codes: `0` = all polled+pushed (or n8n unreachable and
skipped), `1` = partial failure, `2` = config error. It probes reachability first and
**skips gracefully** (exit 0) when n8n is unreachable (e.g. VPN down), unless
`--no-skip-unreachable` is passed. Secrets (`N8N_API_KEY`, `WORKFLOW_HEALTH_HMAC_SECRET`,
`EVENT_ROUTER_TOKEN`) come from the environment or `POLLER_ENV_FILE`; the registry
from `POLLER_REGISTRY`.

> Note: `bridge-daemon.py` also contains its own n8n health syncer. If you run the
> standalone poller, you generally do **not** also need the bridge's syncer — pick one
> writer for the workflow-health table to avoid redundant load.

## Operations

### Upgrading from 1.3.0 or older: check the event list first

Since 1.4.0 the router does not start without a readable `taxonomy.yaml` that lists categories.
Older versions started without one and accepted every event unchecked. You are affected only if
that file is missing, empty, invalid or unreadable, or if `categories:` is a YAML list (`- session`)
instead of names with a colon (`session:`), as in the example file. The repository's `docker-compose.yml` mounts
`config.example`, which holds a valid list.

Check **before** you upgrade, while the old version still runs. With Docker Compose, in the
directory of your compose file:

```bash
docker compose exec event-router python -c "import os, yaml; p = os.environ['EVENTS_DIR'] + '/taxonomy.yaml'; t = yaml.safe_load(open(p, encoding='utf-8')); c = t.get('categories') if isinstance(t, dict) else None; print(p, len(c) if isinstance(c, dict) else 0, 'categories')"
```

Without Docker, in the repository, with the Python environment and as the user the router runs as:

```bash
export EVENTS_DIR="${EVENTS_DIR:-$HOME/.claude/events}"   # the value the router uses
python -c "import os, yaml; p = os.environ['EVENTS_DIR'] + '/taxonomy.yaml'; t = yaml.safe_load(open(p, encoding='utf-8')); c = t.get('categories') if isinstance(t, dict) else None; print(p, len(c) if isinstance(c, dict) else 0, 'categories')"
```

The path and a number above 0 (11 for the example list): upgrade. An error or 0: put a list in
place first. In a checkout of this repository, with `EVENTS_DIR` set to the directory on the host
(for Docker: the one mounted at the container's `EVENTS_DIR`):

```bash
cp config.example/taxonomy.yaml "$EVENTS_DIR/taxonomy.yaml"   # replaces a file already there
chmod a+rx "$EVENTS_DIR" && chmod a+r "$EVENTS_DIR/taxonomy.yaml"   # the image runs as uid 10001
```

If you send categories of your own, add them under `categories:` in the same form as the example; the router refuses a category
that is not listed. Then run the check again. There is no setting that accepts every event.

### Persistence & backup

Everything durable lives in the single SQLite file at `DLQ_PATH` (DLQ, routing log,
workflow health, delayed dispatch), plus prune archives in `EVENT_ARCHIVE_DIR`. To back
it up, **stop the router first** (so there is no writer), then copy the file together
with any `-wal`/`-shm` siblings; with Compose, copy out of the `event-router-data`
volume. Do not copy or open it from the host while the router runs. For history you
can also export the routing log through `GET /events`.

### Scaling notes

- The service runs with `--workers 1`. Metrics, the WebSocket client set and browser
  sign-ins are **in-process**, so multiple workers would each keep their own, and a signed-in
  browser would be asked for the token again whenever another worker answers. Keep
  a single worker unless you add shared state. (Multiple workers would still be one
  writer per process; the single-writer rule is about other *programs*.)
- Throughput target (per the source's REQ notes) is ~100 events/sec/category; routing
  is in-process and cheap. The bottleneck is downstream webhook latency, which is why
  slow deliveries can be pushed to delayed dispatch or absorbed by the DLQ.
- A prune holds the write lock one batch at a time, and for the length of `VACUUM`.
  Ingest waits (up to `SQLITE_BUSY_TIMEOUT_MS`) rather than failing.

### Log lines

The service logs every routing decision, config reload and prune summary at `INFO`.
A missing `routing-rules.yaml` or `workflow-registry.yaml` logs nothing and the service runs
with empty defaults. Without a `taxonomy.yaml` that lists categories the router **does not
start**, and says so. The same holds when one of the three files is there but cannot be read.
A reload that finds no categories, or cannot read the file, keeps the list already loaded. The
bridge writes to `BRIDGE_LOG_PATH` (default `/tmp/observability-bridge.log`).

---

Apache-2.0 © 2026 bulletproofsoftware-ai. See [LICENSE](../LICENSE) and [NOTICE](../NOTICE).
