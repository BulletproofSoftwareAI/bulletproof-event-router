This briefing document describes bulletproof-event-router 1.1.3 in Bulletproof suite v1.0.0, released 2026-11-28, public at github.com/BulletproofSoftwareAI/bulletproof-event-router, open for anyone to install.

# Briefing Document: bulletproof-event-router Version 1.1.3

## Executive Summary

`bulletproof-event-router` is an open-source central event dispatcher and FastAPI service designed for multi-agent systems. It provides a single, unified entry point to receive, validate, route, and fan out events to downstream consumers, including n8n webhooks, conductor state files, and direct in-process actions. By acting as an decoupled event backbone, it eliminates the need for complex point-to-point wiring between isolated system components such as Claude Code hooks, cron workflows, orchestrators, and observability sidecars.

The product is published by Bulletproof Software under the Apache-2.0 license. In Bulletproof suite version `v1.0.0` (released 2026-11-28 via installer repository `BulletproofSoftwareAI/bulletproofsoftware`), `bulletproof-event-router` is included at version `1.1.3` (git tag `v1.1.3`, source commit `e6a6e87`).

### Core Architectural Highlights
* **Single-Writer SQLite Persistence:** The service mandates a strict single-writer architecture for its SQLite database (`DLQ_PATH`). The router process is the sole entity permitted to open the database file, eliminating WAL-mode shared-memory mapping corruption (`exit 135`) experienced in earlier host-pruned iterations.
* **Fail-Closed Security Model:** The service requires a HTTP Bearer token (`EVENT_ROUTER_TOKEN`) for every route except `/health`, `/metrics`, and `/static/*`. Unconfigured token settings result in an immediate HTTP 503 response. An optional administrative token (`EVENT_ROUTER_ADMIN_TOKEN`) separates database management operations from event ingestion.
* **Declarative Hot-Reloadable Engine:** Event taxonomy, glob-pattern routing rules, and n8n workflow SLAs are managed in three separate YAML files (`taxonomy.yaml`, `routing-rules.yaml`, `workflow-registry.yaml`). Changes are reloaded automatically without service restarts.
* **Integrated Maintenance & Recovery:** Features built-in retention pruning, automated JSONL.GZ archiving, bounded exponential-free retries via a Dead-Letter Queue (DLQ), delayed dispatch debouncing, and event deduplication.

---

## Detailed Analysis of Key Themes

### Theme 1: What It Is and How It Works

`bulletproof-event-router` solves the N-to-N integration problem in agentic architectures. Instead of every event producer maintaining direct awareness of consumer endpoints, credentials, and retry policies, producers emit typed JSON payloads to the router.

```
producers                    event-router (:8085)                 consumers
─────────                    ────────────────────                 ─────────
Claude Code hooks ─┐         ┌───────────────────────┐        ┌─ n8n webhooks
  (hook-dispatch)  │  POST   │ validate (taxonomy)   │  POST  │
emit-event.sh ─────┼───────► │ match  (routing-rules)├────────┼─ conductor-state.json
any HTTP client ───┘ /events │ dispatch (3 types)    │        │
                             │ DLQ + retry (sqlite)  │  logs  └─ direct (log / ws)
                             │ routing_log (sqlite)  ├──────────► dashboard "/"
                             │ workflow_health       │           + WebSocket "/ws"
                             └──────────┬────────────┘
                                        │ routing_log (read-only)
                             ┌──────────▼────────────┐
                             │ runtime/ producers &  │  (all downstream mirrors
                             │ bridge-daemon (opt-in)│   OFF unless env-configured)
                             └───────────────────────┘
```

#### Lifecycle of an Event
1. **Ingest (`POST /events`):** Accepts events containing four required fields: `category`, `type`, `source`, and `payload`. Omitted `timestamp` and `correlation_id` values are auto-populated. By default, ingestion is fire-and-forget, returning HTTP 202 within 50 ms (or `{"status":"queued"}` if routing runs long). Synchronous decisions can be requested via `POST /events/sync`.
2. **Validation:** Validates event categories against `taxonomy.yaml`. The category must be a taxonomy key containing no dots. Unknown categories are rejected with a `rejected` status. Unknown event types within a recognized category are accepted to allow growth.
3. **Routing & Fan-Out:** Matches events against rules in `routing-rules.yaml` using Unix glob patterns (`fnmatch`) evaluated against event strings or category/type fields. Single events can match multiple rules and fan out to multiple consumers.
4. **Dispatch:** Delivers payloads to configured consumer types:
   * `webhook` / `n8n_webhook`: Unsigned HTTP POST delivery to webhooks built from `N8N_BASE_URL` or environment overrides (`url_env`).
   * `conductor` / `conductor_state_update`: Assigns the complete event object to a specified dot-path field inside a `conductor-state.json` file.
   * `direct` / `direct_action`: In-process operations restricted to `log_event` (structured logging) or `broadcast_ws` (pushing to active `/ws` WebSocket clients).
5. **Recovery & DLQ:** Delivery failures are routed to a SQLite-backed Dead-Letter Queue. An automated background worker retries failed items up to `DLQ_MAX_RETRIES` (default 3) on a fixed schedule (`DLQ_RETRY_INTERVAL_SECONDS`, default 60s) without backoff. Exhausted items can be manually replayed via API endpoints.
6. **Observation & Monitoring:** Logs routing decisions to SQLite (`routing_log`), aggregates n8n workflow execution against defined SLAs, tracks metrics, streams events over `/ws`, and serves a status UI at `/`.

---

### Theme 2: Design and Safety Properties

#### The Single-Writer Rule
The most critical operational constraint of `bulletproof-event-router` is the **Single-Writer Rule**. All persistent state—including the routing log, DLQ entries, delayed dispatches, and workflow health metrics—is stored in a single SQLite file specified by `DLQ_PATH`. 

Prior to version 1.1.0, host-side cron jobs executed `DELETE` and `VACUUM` operations against the WAL-mode SQLite file while the running Docker container wrote to it across a Docker Desktop bind mount. Because SQLite's shared-memory WAL index (`-shm`) locking does not hold across network or container mount boundaries, host-side access caused fatal database corruption and SIGBUS crashes (`exit 135`).

Under the single-writer architecture:
* The router process is the **only** entity permitted to open the SQLite file. No host cron jobs, read-only pollers, `sqlite3` CLI tools, or `docker exec` commands may access the file directly.
* Incremental log tailing is performed over HTTP via `GET /events?after_id=<id>`.
* Retention and database size caps are enforced internally by `app/retention.py` on a schedule (`PRUNE_INTERVAL_SECONDS`) or via `POST /admin/prune`.
* Connections utilize `SQLITE_BUSY_TIMEOUT_MS` (default 30,000 ms), forcing ingestion requests to wait during internal pruning transactions rather than failing with "database is locked" errors.

#### Security & Authentication Architecture
* **Fail-Closed Default:** If `EVENT_ROUTER_TOKEN` is not set, all endpoints except `/health`, `/metrics`, and `/static/*` respond with HTTP 503 Service Unavailable.
* **Token Verification:** Incoming HTTP requests must present the token via standard `Authorization: Bearer <token>` or `X-Router-Token` headers (or `?token=` parameter for WebSocket handshakes). Verification is performed in constant time.
* **Separation of Admin Roles:** Setting `EVENT_ROUTER_ADMIN_TOKEN` isolates administrative routes (`/admin/*`) so ingest senders holding `EVENT_ROUTER_TOKEN` cannot initiate pruning operations.
* **HMAC Workflow Signing:** Health updates submitted to `POST /workflows/{name}/health` require an HMAC-SHA256 signature header (`X-Workflow-Health-Signature`) verified against `WORKFLOW_HEALTH_HMAC_SECRET` in constant time (`hmac.compare_digest`). Unset secrets disable the endpoint (HTTP 503).
* **Container Isolation:** Container images run strictly as non-root `appuser` (uid 10001) with pre-chowned directories (`/events`, `/app/data`).

---

### Theme 3: Configuration and Administration

The router reads its operational configuration from three primary YAML files located within `EVENTS_DIR` (defaults to `~/.claude/events` if unset):

| Configuration File | Primary Purpose | Key Features & Constraints |
| :--- | :--- | :--- |
| `taxonomy.yaml` | Defines allowed event categories & schemas | Contains 11 shipped categories (session, memory, agent, governance, security, infra, schedule, git, external, recovery, cost). Unknown categories are rejected. |
| `routing-rules.yaml` | Maps events to consumer delivery rules | Supports glob matching, fan-out, delayed dispatch (`delay_seconds`), and deduplication (`dedup_key`). Rules must live under `routes:`. |
| `workflow-registry.yaml` | Registers n8n workflows & SLAs | Defines expected execution intervals and SLAs for workflow health monitoring. |

#### Core Environment Variables

| Variable Name | Default Value | Description / Behavior |
| :--- | :--- | :--- |
| `EVENT_ROUTER_TOKEN` | *(unset)* | **Required.** Bearer token for protected endpoints. Unset causes HTTP 503. |
| `EVENT_ROUTER_ADMIN_TOKEN` | *(unset)* | Optional. Restricts `/admin/*` endpoints to administrative callers. |
| `EVENTS_DIR` | `~/.claude/events` | Directory containing the three main YAML configuration files. |
| `DLQ_PATH` | `$EVENTS_DIR/dead-letter-queue.sqlite` | Path to single SQLite database file. |
| `N8N_BASE_URL` | `http://localhost:5678` | Base URL for n8n target webhooks. |
| `SQLITE_BUSY_TIMEOUT_MS` | `30000` | SQLite busy handler timeout in milliseconds. |
| `SQLITE_JOURNAL_MODE` | `WAL` | SQLite journal mode (`WAL`, `DELETE`, `TRUNCATE`, `PERSIST`). |
| `PRUNE_INTERVAL_SECONDS` | `86400` | Internal database retention check cadence (0 disables). |
| `EVENT_DB_RETENTION_DAYS` | `30` | Fallback age threshold for pruning database rows. |
| `EVENT_DB_MAX_SIZE_MB` | `100` | Database size cap (DB + WAL). Triggers deletion of oldest log rows above 90% capacity. |
| `EVENT_ARCHIVE_DIR` | `<dir of DLQ_PATH>/archives` | Destination for `.jsonl.gz` compressed retention archives. |
| `EVENT_ARCHIVE_RETENTION_DAYS`| `90` | Storage threshold for retention archive files. |

---

### Theme 4: Installation, Setup, and Runtime Ecosystem

#### Software Dependencies & Software Bill of Materials (SBOM)
`bulletproof-event-router` requires Python 3.12 (`python:3.12-slim`). Its production runtime set consists of exactly 7 direct pinned Python packages and 17 transitive dependencies (24 components total, 100% OSI-approved open-source licenses):

* **Direct Dependencies:** `fastapi` (0.140.7), `httpx` (0.28.1), `jinja2` (3.1.6 — pinned to remediate sandbox breakout CVE GHSA-cpwx-vrp4-4pq7), `pydantic` (2.10.4), `PyYAML` (6.0.2), `starlette` (1.3.1), `uvicorn` (0.34.0 [standard]).
* **Optional Dependencies:** `psycopg2` (required only if enabling the optional PostgreSQL data-plane lineage mirror in `runtime/bridge-daemon.py`).

#### Deployment & Execution Options
* **Native Execution:**
  ```bash
  pip install -r requirements.txt
  export EVENTS_DIR=~/.config/event-router
  export EVENT_ROUTER_TOKEN=$(python3 -c "import secrets; print(secrets.token_urlsafe(32))")
  uvicorn app.main:app --host 127.0.0.1 --port 8085
  ```
* **Docker Container Execution:**
  ```bash
  docker build -t bulletproof-event-router .
  docker run -p 127.0.0.1:8085:8085 \
    -e EVENTS_DIR=/config -e EVENT_ROUTER_TOKEN \
    -v "$PWD/config.example:/config:ro" \
    -v event-router-data:/events \
    bulletproof-event-router
  ```
  *Note:* Production containers must mount a named volume (`event-router-data`) rather than host bind mounts to prevent host tools from violating the Single-Writer Rule.

#### The Runtime Layer (`runtime/`)
The repository includes a turnkey suite of client scripts and integration daemons:

* `emit-event.sh`: Fire-and-forget CLI wrapper that passes tokens to `curl` via standard input to prevent secret exposure in process lists.
* `hook-dispatch.py`: Translates Claude Code hook payloads on stdin into router events. Reads tokens from `EVENT_ROUTER_TOKEN_FILE` (default `${CLAUDE_CONFIG_DIR:-$HOME/.claude}/state/event-router-token`). Enforces strict file permissions (mode `0600`) and issues a warning if group/world readable.
* `bridge-daemon.py`: Continuous tailing daemon that polls `GET /events?after_id=` and mirrors events to opt-in downstream systems (runtime-security, data-plane Postgres, metrics-engine, agent-economics). Downstreams remain inactive unless explicitly enabled via environment variables.
* `launch-bridge.sh`: Environment collector wrapper for the bridge daemon.
* `prune_event_db.py` / `prune-event-db.sh`: API client triggering `POST /admin/prune`.
* `n8n-health-poller.py`: External observer polling n8n execution history and pushing aggregate health metrics to the router's HMAC endpoint.

---

### Theme 5: Version History and Recent Improvements (1.1.0 – 1.1.3)

#### Version 1.1.3 (2026-11-14)
* **CI Test Gate Enforcement (#3):** Modified `.github/workflows/ci.yml` so that test failures or empty pytest collections no longer swallow exit status, ensuring CI workflows correctly register test failures.
* **Runtime Test Fix (#3):** Updated `tests/runtime/test_single_writer_runtime.py` to recursively inspect all regular files under `runtime/` while ignoring `__pycache__` directories and `*.pyc` files generated during CI compilation.
* **CI Runner Alignment (#2):** Configured CI and CodeQL gate jobs to run on self-hosted runners defined by `BP_RUNNER_LINUX`, falling back to `ubuntu-latest`.
* **Code Scanning Optimization (#1):** CodeQL analysis is dynamically skipped while repository code scanning features are unavailable.
* **Documentation Maintenance:** Fixed organizational links in `SECURITY.md` to point to `BulletproofSoftwareAI`.

#### Version 1.1.2 (2026-11-04)
* **SBOM Alignment:** Corrected `docs/SBOM.md` to map exactly to the 7 direct and 17 transitive runtime dependencies (added `annotated-doc` and `typing-inspection`, removed `sniffio`). Documented 5 test-only components (`pytest`, `pluggy`, `iniconfig`, `packaging`, `Pygments`).
* **Endpoint Documentation:** Listed `/static/*` alongside `/health` and `/metrics` as unauthenticated paths.

#### Version 1.1.1 (2026-11-04)
* **Direct Consumer Failure Handling:** Fixed issue where direct consumers with unrecognized actions silently reported success. Unimplemented actions now record failure (`fail:`), route events to the DLQ, and return an `all_failed` decision.
* **Conductor Action Integrity:** Guarded conductor consumers against invalid state operations; only default field assignments are permitted, while invalid actions fail without mutating files.
* **Exhausted DLQ Replay:** Enabled manual replay (`POST /dlq/{id}/replay` and bulk replay) for exhausted DLQ entries that exceeded automatic retry limits.
* **Lineage Resilience:** Modified `bridge-daemon.py` startup logic so that unreachable PostgreSQL lineage databases log and retry gracefully rather than crashing the bridge.
* **Config Cleansing:** Removed unimplemented sample features from `routing-rules.yaml` and merged obsolete `wildcard_routes:` into standard `routes:`. Removed unused `DLQ_BACKOFF_MS_BASE`, `/healthz`, and `/readyz`.

#### Version 1.1.0 (2026-10-29)
* **Single-Writer Implementation:** Eliminated container crashes (`exit 135`) by moving retention logic into the router process (`app/retention.py`). Introduced `POST /admin/prune`, `GET /events?after_id=`, and `EVENT_ROUTER_ADMIN_TOKEN`.
* **Runtime Layer Porting:** Integrated turnkey runtime scripts (`bridge-daemon.py`, `hook-dispatch.py`, `emit-event.sh`, `n8n-health-poller.py`) and dev test suites.
* **Security Hardening:** Mandated token authentication across all operational routes. Converted Docker storage patterns from host bind mounts to isolated named volumes (`event-router-data`).

---

## Important Quotes with Context

> "The router process is the only thing that may open that file."
> — **`docs/ADMINISTRATOR.md` (The Single-Writer Rule)**

*Context:* This statement establishes the core architectural boundary of the system's persistence layer. It explains why external host scripts, cron jobs, or read-only SQLite inspection tools must never open the active database file (`DLQ_PATH`). Violating this constraint breaks SQLite's WAL-mode shared-memory mapping across Docker container boundaries, leading to database corruption and container termination (`exit 135`).

> "A missing taxonomy.yaml fails open (accepts all events)."
> — **`docs/ADMINISTRATOR.md` (Known Gaps)**

*Context:* Highlights an essential operational edge case. If `EVENTS_DIR` lacks a valid `taxonomy.yaml` configuration, the service issues a warning log but continues running, accepting all incoming events without performing category validation. Production deployments must ensure taxonomy files are properly deployed to prevent invalid data ingestion.

> "Every route except /health, /metrics and /static/* needs the router token."
> — **`docs/SECURITY.md` & `docs/ADMINISTRATOR.md`**

*Context:* Defines the zero-trust security posture of the router. Unless an endpoint is explicitly exempted for liveness monitoring or static asset rendering, requests lacking a valid Bearer token are rejected. If no token is configured at startup (`EVENT_ROUTER_TOKEN`), the system fails closed by returning HTTP 503 to all functional requests.

> "Outbound webhooks are unsigned."
> — **`docs/ADMINISTRATOR.md` & `docs/HOW-TO-USE.md`**

*Context:* Notes a specific boundary in the event dispatch mechanism. When delivering payload notifications to external webhooks, the router does not append cryptographic signature headers. Downstream consumers requiring message authenticity must reside on secured private networks or implement application-level checks.

> "CI fails when a test fails (#3)."
> — **`CHANGELOG.md` (Version 1.1.3)**

*Context:* Describes the primary continuous integration fix implemented in version 1.1.3. Previously, `.github/workflows/ci.yml` swallowed pytest exit status codes, allowing workflow jobs to report success even if underlying test assertions failed or collected zero tests.

---

## Actionable Insights

### Operational & Administrative Recommendations

1. **Strictly Enforce Token File File Permissions:**
   When using `hook-dispatch.py` or shell hooks, store authentication tokens in `${CLAUDE_CONFIG_DIR:-$HOME/.claude}/state/event-router-token` using explicit file permissions mode `0600`. Run the following installation sequence:
   ```bash
   CFG="${CLAUDE_CONFIG_DIR:-$HOME/.claude}"
   mkdir -p "$CFG/state"
   install -m 600 /dev/null "$CFG/state/event-router-token"
   printf '%s\n' "$EVENT_ROUTER_TOKEN" > "$CFG/state/event-router-token"
   ```

2. **Always Use Named Volumes in Containerized Deployments:**
   Never mount host directory bind mounts directly to `/events` inside Docker containers. Always deploy containers using Docker named volumes (e.g., `-v event-router-data:/events`), preventing host-side processes from attempting direct SQLite file access.

3. **Separate Ingestion and Administrative Tokens:**
   Configure `EVENT_ROUTER_ADMIN_TOKEN` distinctly from `EVENT_ROUTER_TOKEN` in environments where event producers (such as automated hooks or third-party webhooks) are less trusted than system operators. This prevents ingest clients from invoking administrative prune endpoints (`POST /admin/prune`).

4. **Verify Endpoint Access Options for Dashboards:**
   The browser UI served at `/` sits behind the router token authentication layer. Because browser visits cannot easily inject Bearer token headers into HTTP requests or standard WebSocket handshakes, direct browser visits will return HTTP 401. Administrators should rely on JSON API querying endpoints (`GET /events`, `GET /dlq`, `GET /workflows`) authenticated via standard headers or tools like `curl`.

5. **Explicitly Configure Opt-in Runtime Mirrors:**
   When running `bridge-daemon.py`, be aware that downstream security, data-plane Postgres, and economics cost mirrors default to **disabled** (`OFF`). To enable mirrors, explicitly populate `RUNTIME_SECURITY_URL`, `DATA_PLANE_DSN`, `OBSERVABILITY_BRIDGE_PG_PASSWORD`, and `ECONOMICS_DSN` in the daemon's environment or `BRIDGE_ENV_FILE`.