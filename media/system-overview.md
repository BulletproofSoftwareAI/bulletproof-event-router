# bulletproof-event-router 1.5.0: system overview

This page describes bulletproof-event-router 1.5.0, released 2027-01-01. The README and `docs/` say more about each part.

## What it does

The event router is one place that programs send their events to, on port 8085. It checks each event, looks up who
should get it, and passes it on. A program that sends events does not need to know who reads them.

## The way of an event

1. A program sends the event to `POST /events`. It has a category, a type, a source and a payload.
2. The category must be in `taxonomy.yaml`. An unknown one is rejected. Since 1.4.0 the router does not start
   without that list.
3. The rules in `routing-rules.yaml` say who gets it. One event can match several rules.
4. The router delivers it and writes the decision to its log.
5. A delivery that fails is kept and tried again every 60 seconds, three times by default. After that you can send it
   again yourself. After 30 days by default it is deleted, delivered or not.

`POST /events` does not wait long for the routing. `POST /events/sync` always answers with the decision.

## Where events can go

| Target | What happens |
|---|---|
| Webhook | An HTTP call, for example to an n8n workflow. |
| Conductor state | The event is written into a field of `conductor-state.json`. |
| Direct | A log entry, or a message to connected WebSocket clients. |

The example configuration needs no n8n. Its webhook rules are there, but commented out.

## A fixed format: events/v1

Since 1.2.0 the format of events, answers and webhook calls is written down in `contracts/events-v1.schema.json`.
The running router serves the same file at `GET /contracts/events/v1`. Text or numbers that cannot be written as JSON
get a clear 422 instead of an error in the router.

## Access and health

Every route except `/health`, `/metrics`, `/static/*` and the sign-in form needs the token from `EVENT_ROUTER_TOKEN`. If none is set, those
routes answer 503. A second token for `/admin/*` is optional.
A person with a browser enters the same token in a form and stays signed in for up to 12 hours (new in 1.5.0).

Since 1.3.0 `GET /health` follows health/v1, the suite's common format. It says `ok`, `degraded` while failed
deliveries wait, or `down` with HTTP 503 when the router cannot read its own database.

## One program, one database

Only the router may open its SQLite file. Everything else reads through `GET /events?after_id=…`. In an earlier version a
second program on the host opened the file, and that damaged it. The router also cleans up old entries itself,
after 30 days by default.

## Sending events

`runtime/` holds small programs that send events: `hook-dispatch.py` for Claude Code hooks, `emit-event.sh` for scripts,
and a bridge that copies events to other tools. The bridge's targets are off until you set them. One is
different: it reads the health of n8n workflows when a local container named `n8n` has an API key. An empty
`N8N_CONTAINER` turns that off.

## Try it

```bash
git clone https://github.com/BulletproofSoftwareAI/bulletproof-event-router.git
cd bulletproof-event-router
cp .env.example .env
python3 -c "import secrets; print('EVENT_ROUTER_TOKEN=' + secrets.token_urlsafe(32))" >> .env
docker compose up -d
curl -s http://127.0.0.1:8085/health
```

The `docker-compose.yml` in the repository starts the release before, 1.4.0, which has no sign-in form. To start
1.5.0, see [Use the image of this release](../docs/INSTALL.md#use-the-image-of-this-release).

## Known limits

- There is one shared token: no personal accounts, and no record of who signed in.
- Retries come at a fixed pace. The pause between them does not grow.
- Webhook calls are not signed.
