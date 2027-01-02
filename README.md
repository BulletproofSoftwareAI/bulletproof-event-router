# bulletproof-event-router

**A central event dispatcher: receive events, match routing rules, fan out to n8n / state / actions.**

![bulletproof-event-router — overview](docs/media/infographic.png)

> 📺 **Media:** a generated slide deck, explainer video, and briefing document live in
> [`media/`](media/). Full documentation is in [`docs/`](docs/) (start with
> [OVERVIEW](docs/OVERVIEW.md)). The briefing describes 1.5.0, the
> infographic and deck describe 1.3.0; the video is still the one for 1.1.3. The docs describe the current release
> and are authoritative.

`bulletproof-event-router` is a FastAPI service that gives a multi-agent system a single
place to emit events and have them routed. It validates events against a taxonomy,
matches them against glob-pattern routing rules, and dispatches to three consumer types
— n8n webhooks, state updates, and direct actions — with a dead-letter queue and replay
for failed deliveries.

## What it does

- **Receive** events via `POST /events` (fire-and-forget by default).
- **Validate** against a versioned event taxonomy (`taxonomy.yaml`).
- **Route** with glob patterns (`routing-rules.yaml`), hot-reloaded without restart.
- **Dispatch** to n8n webhooks, conductor state, or direct actions.
- **Recover** — failed deliveries land in a SQLite dead-letter queue with replay.
- **Observe** — logs every routing decision, tracks workflow health against SLA,
  propagates correlation IDs, and serves a small dashboard page at `/`
  ([sign in with the router token](docs/ADMINISTRATOR.md#sign-in-with-a-browser)).
- **Retain** — prunes and archives its own database on a schedule or via
  `POST /admin/prune`, so nothing else ever has to open the file.
- **Authenticate** — every route except `/health`, `/metrics` and `/static/*` needs a bearer token,
  or a browser session opened with it.

## Configuration

The service reads three YAML files from `EVENTS_DIR`:

| File | Purpose |
|------|---------|
| `taxonomy.yaml` | Event categories + payload schemas |
| `routing-rules.yaml` | Event → consumer routing (glob patterns) |
| `workflow-registry.yaml` | Known n8n workflows + SLAs |

Working examples ship in [`config.example/`](config.example/). Copy them to your events
directory and point the service at it:

```bash
mkdir -p ~/.config/event-router
cp config.example/*.yaml ~/.config/event-router/
export EVENTS_DIR=~/.config/event-router
```

The router does not start without `taxonomy.yaml`; the other two files are optional.
`EVENTS_DIR` defaults to `~/.claude/events` if unset. `DLQ_PATH` overrides the
dead-letter-queue location.

## Run it

The router refuses every request except `/health`, `/metrics` and `/static/*` until
`EVENT_ROUTER_TOKEN` is set (fail closed):

```bash
pip install -r requirements.txt
export EVENTS_DIR=~/.config/event-router   # holding the 3 yaml files
export EVENT_ROUTER_TOKEN=$(python3 -c "import secrets; print(secrets.token_urlsafe(32))")
uvicorn app.main:app --host 127.0.0.1 --port 8085
```

Or with Docker Compose (the example config, a named volume for the database, and
`127.0.0.1:8085`; set `EVENT_ROUTER_PORT` in `.env` to move the host port):

```bash
cp .env.example .env
python3 -c "import secrets; print('EVENT_ROUTER_TOKEN=' + secrets.token_urlsafe(32))" >> .env
docker compose up -d   # pulls the published image (pinned by digest in docker-compose.yml)
curl -s http://127.0.0.1:8085/health
export EVENT_ROUTER_TOKEN=$(sed -n 's/^EVENT_ROUTER_TOKEN=//p' .env | tail -1)
```

This `docker-compose.yml` still starts the previous release, 1.4.0, which has no sign-in form. To start the
current release, see [Use the image of this release](docs/INSTALL.md#use-the-image-of-this-release).

The example config needs nothing else: its n8n webhook handlers ship commented out,
so events route without n8n and nothing lands in the dead-letter queue. Port 8085 is
this repo's row in the suite's shared [port table](https://github.com/BulletproofSoftwareAI/bulletproof-marketplace/blob/main/PORTS.md).

Or via Docker:

```bash
docker build -t bulletproof-event-router .
docker run -p 127.0.0.1:8085:8085 -e EVENTS_DIR=/config -e EVENT_ROUTER_TOKEN \
  -v $PWD/config.example:/config:ro -v event-router-data:/events bulletproof-event-router
```

Emit an event. Every event needs `category`, `type`, `source`, and a `payload`
(the `category` must be a taxonomy key with no dots):

```bash
curl -X POST http://localhost:8085/events \
  -H "Authorization: Bearer $EVENT_ROUTER_TOKEN" \
  -H 'Content-Type: application/json' \
  -d '{"category":"session","type":"start","source":"my-app","payload":{"session_id":"abc"}}'
```

`POST /events` answers **202**. The body is the routing decision
(`{"status":"routed","matched_rules":[...],"consumers_targeted":N,...}`) if routing
finished within 50 ms, otherwise `{"status":"queued"}` while routing completes in the
background. Use `POST /events/sync` to always get the decision.

## Environment

| Var | Default | Purpose |
|-----|---------|---------|
| `EVENT_ROUTER_TOKEN` | (unset) | **Required.** Bearer token for every route except `/health`, `/metrics`, `/static/*`. Unset = 503. |
| `EVENT_ROUTER_ADMIN_TOKEN` | (unset) | Optional separate token for `/admin/*` (prune). |
| `BROWSER_SIGNIN` | `1` | `0` switches the browser sign-in off. |
| `EVENTS_DIR` | `~/.claude/events` | Directory holding the 3 YAML configs |
| `DLQ_PATH` | `$EVENTS_DIR/dead-letter-queue.sqlite` | The router's SQLite database (DLQ, routing log, health) |
| `N8N_BASE_URL` | `http://localhost:5678` | n8n base for webhook dispatch |
| `PRUNE_INTERVAL_SECONDS` | `86400` | Built-in retention schedule (`0` = off) |
| `EVENT_DB_RETENTION_DAYS` / `EVENT_DB_MAX_SIZE_MB` | `30` / `100` | Retention fallbacks (`routing-rules.yaml` `dead_letter:` wins) |

The full list (SQLite tuning, archives, runtime clients) is in
[docs/ADMINISTRATOR.md](docs/ADMINISTRATOR.md) and [`.env.example`](.env.example).

## One writer: nothing else opens the database

The router is the **only** program that may open its SQLite file — not a host cron
job, not a read-only poller, not `docker exec` into the container. Reads go through
`GET /events?after_id=…`; retention runs inside the router (scheduled, or
`POST /admin/prune`). Earlier versions pruned from the host while the container wrote
the same WAL-mode file over a Docker Desktop bind mount; that corrupted the database
and crashed the router with exit 135. Details:
[docs/ADMINISTRATOR.md](docs/ADMINISTRATOR.md#the-single-writer-rule-read-this-first).

## Runtime layer (`runtime/`)

The router receives events — something has to *send* them. The `runtime/` directory
bundles the pieces that produce and mirror events, so the system is turnkey. Every
script sends `EVENT_ROUTER_TOKEN` (or reads it from `EVENT_ROUTER_TOKEN_FILE`), and
none of them opens the router database:

| Script | Role |
|--------|------|
| `hook-dispatch.py` | Reads a Claude Code hook payload from stdin and POSTs a derived event to the router. Wire this into your hooks. |
| `emit-event.sh` | Fire-and-forget CLI emitter: `emit-event.sh <category> <type> <payload-json>`. Never blocks. |
| `bridge-daemon.py` | Optional. Tails the routing log through the API and mirrors events into downstream consumers (runtime-security, a data-plane Postgres, metrics-engine cost backfill, economics live rate). **All downstream targets are opt-in** — each is skipped unless its URL/DSN env var is set, except the n8n workflow-health sync: `launch-bridge.sh` reads `N8N_API_KEY` from a local container named `n8n` (`N8N_CONTAINER`, set it empty to turn this off). |
| `launch-bridge.sh` | Portable wrapper that collects the bridge's secrets and runs the bridge daemon. |
| `prune_event_db.py` / `prune-event-db.sh` | Optional scheduler entry point: asks the router to prune (`POST /admin/prune`). |
| `n8n-health-poller.py` | Polls n8n executions and updates the router's workflow-health table. |

Hooks read the token from `${CLAUDE_CONFIG_DIR:-$HOME/.claude}/state/event-router-token`
(Claude Code may run them with a scrubbed environment). Create that file mode 0600
before the token goes in:

```bash
CFG="${CLAUDE_CONFIG_DIR:-$HOME/.claude}"
mkdir -p "$CFG/state"
install -m 600 /dev/null "$CFG/state/event-router-token"
printf '%s\n' "$EVENT_ROUTER_TOKEN" > "$CFG/state/event-router-token"
ls -l "$CFG/state/event-router-token"    # → -rw------- (owner read/write only)
```

`hook-dispatch.py` prints one stderr warning (never the token) if the file is group- or
world-readable, and still delivers the event.

**The bridge's downstream integrations are all optional.** Out of the box the bridge
does nothing harmful — it only writes to runtime-security / data-plane / metrics /
economics if you set `RUNTIME_SECURITY_URL`, `DATA_PLANE_DSN`, `ECONOMICS_DSN`, etc.
Unset = that mirror is skipped. The one exception is the n8n health sync, which
`launch-bridge.sh` enables when a local container named `N8N_CONTAINER` (default `n8n`)
holds an `N8N_API_KEY`; set `N8N_CONTAINER=` to keep it off. No credentials are
shipped; see `.env.example`.
Default paths derive from `CLAUDE_CONFIG_DIR` (default `~/.claude`).

### Emit an event from a hook

```bash
# fire-and-forget from any hook or script (EVENT_ROUTER_TOKEN exported):
runtime/emit-event.sh session start '{"session_id":"abc"}'
```

## Place in the Bulletproof suite

The router is a component of
[bulletproofsoftware](https://github.com/BulletproofSoftwareAI/bulletproofsoftware), which
runs the Bulletproof tools as one Docker Compose stack. Its
[v1.1.0](https://github.com/BulletproofSoftwareAI/bulletproofsoftware/releases/tag/v1.1.0)
release records:

- `components.lock` pins this repository at tag `v1.1.4`
  (`c093f7a2ba5783d8af69ea6a672dfad4a0bd0e4d`), for the `python-services` image. `v1.2.0`
  (the events/v1 contract) and later are not in that release.
- The stack takes `app/`, `requirements.txt` and `config.example/taxonomy.yaml` from this
  repository, with routing rules and a workflow registry of its own. It does not take
  `runtime/`: none of the hook, bridge or poller scripts runs in the stack.
- The router runs in its own `event-router` container, with `DLQ_PATH` and the archives on
  the `event-router-data` volume and its token read from a secret file. The stack's front door
  serves it under `/api/event-router/`, stripping the prefix, once setup is complete; the
  router's own bearer token still guards it there. The front door answers `/metrics` and
  `/static/*` under that prefix with 404.

## Versioning & updates

The version lives in one place, [`app/__init__.py`](app/__init__.py), and is reported by
`GET /health` and the OpenAPI document. Changes and any config migration a user must do
are listed in [CHANGELOG.md](CHANGELOG.md).

## License

Apache-2.0 © 2026 bulletproofsoftware-ai. See [LICENSE](LICENSE) and [NOTICE](NOTICE).
