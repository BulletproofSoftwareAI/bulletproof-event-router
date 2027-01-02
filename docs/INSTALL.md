# Install — bulletproof-event-router

The router is a single FastAPI service with seven pinned Python dependencies. You can
run it directly with `uvicorn`, via Docker, or via Docker Compose (router only; the
optional bridge runs separately, see section 5).

## Requirements

- **Python 3.12** (the Docker image is `python:3.12-slim`).
- The seven runtime dependencies in [`requirements.txt`](../requirements.txt):
  `fastapi`, `starlette`, `uvicorn[standard]`, `httpx`, `pyyaml`, `jinja2`, `pydantic`.
- Optional, only for the `runtime/bridge-daemon.py` mirror: `psycopg2` (Postgres
  client) — **not** in `requirements.txt` because the core service does not need it.
- Optional: Docker / Docker Compose.

## 1. Get the configuration files in place

The service reads three YAML files from `EVENTS_DIR`. Working examples ship in
[`config.example/`](../config.example/). Copy them somewhere and point the service at
that directory:

```bash
mkdir -p ~/.config/event-router
cp config.example/*.yaml ~/.config/event-router/
export EVENTS_DIR=~/.config/event-router
```

If `EVENTS_DIR` is unset it defaults to `~/.claude/events`. The router does not
start without a `taxonomy.yaml` that lists the event categories. The other two files are
optional: without them it runs with empty defaults.

## 2a. Run directly with uvicorn

The router refuses every request except `/health`, `/metrics` and `/static/*` until it has a token:

```bash
pip install -r requirements.txt
export EVENTS_DIR=~/.config/event-router
export EVENT_ROUTER_TOKEN=$(python3 -c "import secrets; print(secrets.token_urlsafe(32))")
uvicorn app.main:app --host 127.0.0.1 --port 8085
```

Confirm it is up:

```bash
curl -s http://localhost:8085/health | python3 -m json.tool
# → {"status":"ok", "taxonomy_loaded":true, "routes_loaded":true, ...}
```

## 2b. Run with Docker

The [`Dockerfile`](../Dockerfile) builds a minimal image that runs as a **non-root**
user (`appuser`, uid 10001) and includes a `/health` HEALTHCHECK.

```bash
docker build -t bulletproof-event-router .
docker run -p 127.0.0.1:8085:8085 \
  -e EVENTS_DIR=/config -e EVENT_ROUTER_TOKEN \
  -v "$PWD/config.example:/config:ro" \
  bulletproof-event-router
```

The DLQ SQLite file is written under `/events` (owned by `appuser`). Mount a **named
volume** there if you want it to survive container restarts:

```bash
docker run -p 127.0.0.1:8085:8085 \
  -e EVENTS_DIR=/config -e EVENT_ROUTER_TOKEN \
  -v "$PWD/config.example:/config:ro" \
  -v event-router-data:/events \
  bulletproof-event-router
```

Prefer a named volume over a bind mount of a host directory: the router must be the
only program that opens its database, and a bind mount invites host tools to open it
(see [the single-writer rule](ADMINISTRATOR.md#the-single-writer-rule-read-this-first)).

## 2c. Run with Docker Compose

[`docker-compose.yml`](../docker-compose.yml) pulls the router's release image (pinned by
digest), loads `.env`, mounts
`config.example/` read-only, and persists the database in the named volume
`event-router-data`. Copy the env template first and set `EVENT_ROUTER_TOKEN`:

```bash
cp .env.example .env      # set EVENT_ROUTER_TOKEN; all downstream mirrors default OFF
docker compose up -d
docker compose logs -f event-router
```

The exposed host port is `127.0.0.1:${EVENT_ROUTER_PORT:-8085}` (loopback only).

### Use the image of this release

The `docker-compose.yml` inside a release tag names the image of the release before it, because an image
digest exists only after the release. Every release after 1.4.0 therefore attaches
`bulletproof-event-router-docker-compose.yml`: the same file, set to exactly that release's
image. To install one release, check out its tag and put that file in place of `docker-compose.yml`.
Set `v` to the release, newer than 1.4.0. On macOS, write `shasum -a 256` for `sha256sum`:

```bash
v=X.Y.Z
base=https://github.com/BulletproofSoftwareAI/bulletproof-event-router/releases/download/v$v
curl -fsSLO "$base/bulletproof-event-router-docker-compose.yml"
curl -fsSLO "$base/SHA256SUMS"
sha256sum -c --ignore-missing SHA256SUMS &&
  mv bulletproof-event-router-docker-compose.yml docker-compose.yml &&
  docker compose up -d
```

## 3. Emit a first event

```bash
curl -H "Authorization: Bearer $EVENT_ROUTER_TOKEN" -X POST http://localhost:8085/events \
  -H 'Content-Type: application/json' \
  -d '{"category":"session","type":"start","source":"install-test","payload":{"session_id":"abc"}}'
```

With the example configs loaded, `session.start` matches a rule that logs the event
and (optionally) updates a conductor-state file. A synchronous variant for testing
returns the full routing decision:

```bash
curl -H "Authorization: Bearer $EVENT_ROUTER_TOKEN" -X POST http://localhost:8085/events/sync \
  -H 'Content-Type: application/json' \
  -d '{"category":"session","type":"start","source":"install-test","payload":{"session_id":"abc"}}'
# → {"status":"routed","matched_rules":["session.start"],"consumers_targeted":2,...}
```

## 4. (Optional) Run the tests

The repo ships a pytest suite: delayed dispatch / dedup, in-service retention, a
prune-during-ingest concurrency test against a real router process (checks
`PRAGMA integrity_check`), and the runtime clients (`tests/runtime/`):

```bash
pip install -r requirements-dev.txt
pytest -q
# → 291 passed, 1 skipped, 3 subtests passed (the skip is an operator-only check that needs OBS_OLD_PG_LITERAL_SHA256)
```

## 5. (Optional) Wire in the runtime producers

The [`runtime/`](../runtime/) scripts are opt-in. The simplest producer is the CLI
emitter, usable from any hook or script:

```bash
runtime/emit-event.sh session start '{"session_id":"abc"}'
```

To route Claude Code hooks through the router, pipe the hook payload into
`hook-dispatch.py`. Every producer needs `EVENT_ROUTER_TOKEN` (or
`EVENT_ROUTER_TOKEN_FILE`).

Claude Code may run hooks with a scrubbed environment, so hooks read the token from a
file: `${CLAUDE_CONFIG_DIR:-$HOME/.claude}/state/event-router-token` by default. Create it
**mode 0600 before** writing the token into it, in the shell where `EVENT_ROUTER_TOKEN`
is exported (`printf` is a shell builtin, so the token never appears in a process list):

```bash
CFG="${CLAUDE_CONFIG_DIR:-$HOME/.claude}"
mkdir -p "$CFG/state"
install -m 600 /dev/null "$CFG/state/event-router-token"
printf '%s\n' "$EVENT_ROUTER_TOKEN" > "$CFG/state/event-router-token"
ls -l "$CFG/state/event-router-token"    # → -rw------- (owner read/write only)
```

If the file is group- or world-readable, `hook-dispatch.py` still sends the event but
prints one warning on stderr naming the file and the fix (`chmod 600 <file>`). The
warning never contains the token.

The bridge daemon, the prune client and the n8n health
poller are described in [ADMINISTRATOR.md](ADMINISTRATOR.md) — they require additional
env configuration and (for the bridge's Postgres mirrors) `psycopg2`.

## Uninstall

```bash
docker compose down                 # if using compose
docker rmi bulletproof-event-router # remove the image
rm -rf ~/.config/event-router       # remove copied configs
```

The DLQ SQLite file lives wherever `DLQ_PATH` / the mounted volume pointed; delete it
to clear queued/failed events.

---

Apache-2.0 © 2026 bulletproofsoftware-ai. See [LICENSE](../LICENSE) and [NOTICE](../NOTICE).
