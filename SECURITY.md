# Security Policy

This document describes how to report security vulnerabilities in the **event-router** project and the response commitments of the maintainers.

## Supported Versions

| Version Range | Supported |
|---------------|-----------|
| `1.5.x` (current) | Yes — receives security fixes |
| `1.4.x` | Security fixes only, until 2027-04-01 |
| `1.3.x` | Security fixes only, until 2027-04-01 |
| `1.2.x` | Security fixes only, until 2027-03-19 |
| `1.1.x` | Security fixes only, until 2027-03-11 |
| Any pre-release / branch builds | No — use only for testing |

When a new minor or major release ships, the previous minor remains supported for 90 days for security fixes only.

## Reporting a Vulnerability

**Please do NOT open a public GitHub issue for security vulnerabilities.** Public disclosure before a fix is available puts users at risk.

Report vulnerabilities privately via
[GitHub Security Advisories](https://github.com/BulletproofSoftwareAI/bulletproof-event-router/security/advisories/new)
("Report a vulnerability" on the repository's Security tab).

Include the following in your report:

1. **Affected component** — e.g. the dispatch API in `app/main.py`, the workflow-health endpoint, the DLQ retry loop, or a script under `runtime/`
2. **Vulnerability class** — e.g. SSRF, auth bypass, injection, information disclosure, denial of service
3. **Impact** — what an adversary can achieve
4. **Reproduction steps** — a minimal proof of concept
5. **Affected version(s)** — git SHA or release tag
6. **Suggested mitigation** (optional)
7. **Your contact details** — you may report anonymously, but we cannot then acknowledge or credit the report

### Response Targets

| Stage | Target |
|-------|--------|
| Acknowledge receipt | 3 business days |
| Initial severity assessment | 7 business days |
| Fix or documented mitigation for High/Critical | 30 days |
| Public advisory after fix ships | 7 days |

We ask that you allow 90 days before public disclosure, or until a fix ships, whichever comes first.

## Security Model

Understanding what this service does and does not defend against.

### Trust boundaries

- **Every route except `/health`, `/metrics` and `/static/*`**, including event submission (`POST /events`), requires the bearer token `EVENT_ROUTER_TOKEN` (`Authorization: Bearer …` or `X-Router-Token`). When the token is unset the router answers HTTP 503 to everything else (fail closed). `/admin/*` (prune) accepts only `EVENT_ROUTER_ADMIN_TOKEN` when that is set. The token is shared by all senders and events are not signed individually, so keep the port on loopback or a private network and do not expose it to the public internet.
- **Browser sign-in** — a person enters the same token in a form and gets a session cookie. The rules and what they do not cover are in [docs/ADMINISTRATOR.md](docs/ADMINISTRATOR.md#sign-in-with-a-browser).
- **Workflow health (`POST /workflows/{name}/health`)** — needs the router token and an HMAC signature derived from `WORKFLOW_HEALTH_HMAC_SECRET`. If that variable is blank the endpoint is disabled entirely and returns HTTP 503 (it fails closed rather than accepting unauthenticated writes). Set the secret to enable health reporting.
- **Outbound webhooks** — routing rules dispatch to URLs you configure. The router will request whatever URL a rule names, so routing rules are a privileged configuration surface: anyone who can edit `routing-rules.yaml` can make the router issue requests from inside your network. Restrict write access to the config directory accordingly. Outbound webhook requests are unsigned.

### Secrets handling

- Secrets (`EVENT_ROUTER_TOKEN`, `EVENT_ROUTER_ADMIN_TOKEN`, `N8N_API_KEY`, `WORKFLOW_HEALTH_HMAC_SECRET`, `METRICS_BACKFILL_HMAC_SECRET`, `OBSERVABILITY_BRIDGE_PG_PASSWORD`, any downstream DSN) are read from environment variables. The runtime clients can also read the router token from a file (`EVENT_ROUTER_TOKEN_FILE`, default `${CLAUDE_CONFIG_DIR:-~/.claude}/state/event-router-token`); keep it mode 0600. Do not commit populated `.env` files; `.env` is gitignored and only `.env.example` is tracked.
- `runtime/launch-bridge.sh` reads the n8n API key from the running container at start time specifically so the secret does not need to be written into scheduler configuration.
- Downstream mirrors (data-plane, economics, runtime-security, metrics) are **disabled by default**. Each is enabled only by setting its DSN or URL explicitly.

### Data at rest

- The router database (`DLQ_PATH`, SQLite) stores the full payload of **every** event in `routing_log`, and of every failed delivery in `dlq`. The DLQ retry worker purges `dlq` rows after `DLQ_RETENTION_DAYS` (default 30); the retention job prunes both tables after `dead_letter.retention_days` in routing-rules.yaml, else `EVENT_DB_RETENTION_DAYS` (default 30), and trims the oldest routing-log rows past the size cap.
- Pruned rows are first archived as gzip JSONL in `EVENT_ARCHIVE_DIR` and kept for `EVENT_ARCHIVE_RETENTION_DAYS` (default 90).
- `runtime/hook-dispatch.py` puts the first 120 characters of each prompt and the first 160 characters of each Bash command into event payloads.
- If your events carry sensitive data, the database and archives inherit that sensitivity — protect them with filesystem permissions and include them in your retention and deletion policy.

### Not in scope

- The router does not sanitize event payload contents. Handlers that consume the payload are responsible for their own input validation.
- The router does not provide multi-tenancy or per-caller authorization.

## Security Practices in This Repository

- Dependencies are version-pinned in `requirements.txt`.
- CI compiles every Python file and runs the test suite on each push and pull request to `main`; a failing test fails the build.
- GitHub Actions are pinned to full commit SHAs.
- No credentials, private hostnames, or environment-specific endpoints are committed; configuration ships as `.example` files with placeholder values.
