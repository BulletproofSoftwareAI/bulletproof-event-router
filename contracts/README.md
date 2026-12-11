# Contracts

Versioned interfaces that other Bulletproof tools build against. Each contract is a
JSON Schema (2020-12) file in this directory, tested against the running app in
`tests/`, and served by the router so a consumer can check which version it is
talking to.

| Contract | File | Served at | sha256 of the file |
|---|---|---|---|
| events/v1 | [`events-v1.schema.json`](events-v1.schema.json) | `GET /contracts/events/v1` | `8ddd2cb337d53ee2822d6734723ed58522f52d021e3b8287a09523bda4142134` |

## events/v1

What the router accepts and returns on its event routes:

| Route | Document | Schema |
|---|---|---|
| `POST /events`, `POST /events/sync` (request body) | event envelope | root schema (`$defs/envelope`) |
| `POST /events` (202), `POST /events/sync` (200 or 422) | routing result, `queued` or `rejected` | `$defs/emit_response` |
| Body POSTed to a webhook consumer | envelope plus `event_id`, with `timestamp` and `correlation_id` filled in | `$defs/delivered_event` |
| `GET /events?after_id=<id>&limit=<1-1000>`, `GET /events` | pull response `{events, count}` | `$defs/pull_response` |
| `GET /events/{event_id}` | one routing-log row | `$defs/routing_log_row` |

To validate one of the named documents, reference it by the schema's `$id`, for
example `{"$ref": "urn:bulletproof:contract:events:v1#/$defs/pull_response"}`.

Error responses are outside events/v1: a body that fails request validation gets
FastAPI's 422 `{"detail": [...]}`, and the token gate answers 401 or 503 with
`{"detail": "..."}`. Only the 422 from `POST /events/sync` whose body is
`{"status": "rejected", ...}` (the taxonomy refused the category) is an
`emit_response`.

### The envelope

| Field | Required | Type | Notes |
|---|---|---|---|
| `category` | yes | string, no dots | A key of the router's taxonomy. The routed name is `<category>.<type>`. |
| `type` | yes | non-empty string | May contain dots. |
| `source` | yes | non-empty string | Who emitted the event. |
| `payload` | no | object | Omitted means `{}`. |
| `timestamp` | no | RFC 3339 date-time with offset, or null | Omitted or null: the router's receive time. |
| `correlation_id` | no | non-empty string, or null | Omitted or null: the router generates a UUID. |

No other top-level field is allowed: the router would drop it without routing it.

Every string (values and object keys, at any depth in `payload`) must be valid Unicode
text, and every number must be finite. JSON can spell a lone UTF-16 surrogate as an
escape (`"\ud800"`) and a non-finite number as `NaN`, `Infinity` or an overflowing
literal such as `1e400`; none of these has a UTF-8 JSON form, so the router refuses them
with a 422 that names the field (and the path inside `payload`). JSON Schema cannot
express either rule, so the schema does not carry them; the router enforces them.

### What the routing log keeps

A routing-log row records the routing decision, not the whole envelope. It stores
`category`, `type`, `correlation_id` and the payload (as `payload_json`, JSON text,
null when the payload was empty). It does not store `source` or the envelope's
`timestamp`; a row's `timestamp` is when the router logged the decision.
`matched_rules`, `consumers_targeted` and `delivery_status` are JSON text holding a
list of strings, not arrays. `id` is the cursor for `after_id`.

A pull consumer that needs a value the row does not keep must find it in the
payload. The kernel mapping below relies on that.

### Where the router is more lenient than the contract

The router's behaviour is unchanged by this contract. It still accepts, and routes,
some requests the contract refuses: an empty `type` or `source`, an empty
`correlation_id` (replaced by a generated UUID), a `timestamp` that is not RFC 3339,
and unknown top-level fields (dropped). Producers must send what the contract says.
`tests/test_events_v1_contract.py` pins each of these cases, so tightening the
router later is a visible change.

### Evolution

- The file is pinned by sha256 in the router's tests and in every consumer's
  vendored copy. Any byte change is a contract change: update the table above and the
  pin in `tests/test_events_v1_contract.py`, and every consumer re-vendors the file.
- Within v1, response documents (`emit_response`, `routing_log_row`,
  `pull_response`) may gain fields; consumers ignore fields they do not know.
  Removing or retyping a field, or refusing a request v1 allows, needs `events/v2`
  alongside v1.

## Kernel audit-event v1 inside events/v1

conductor-kernel defines its own envelope, `audit-event v1`
(`schemas/events/audit-event.schema.json`,
`$id: https://schemas.conductor-kernel.example/events/audit-event.v1.schema.json`).
events/v1 embeds that schema unchanged as `$defs/kernel_audit_event_v1` (the tests
check its canonical-JSON sha256,
`eb8d7de17562e7260e34129d29c9891cff3df81598f31b94540b367a6e8ae3e9`, taken from
kernel commit `672a8d1e`) and carries audit events as `governance.audit_event`,
which the example taxonomy already defines.

### Mapping: audit-event v1 to events/v1

| events/v1 field | Value |
|---|---|
| `category` | `"governance"` |
| `type` | `"audit_event"` |
| `source` | `parent_id` (`<stream_id>:<node_id>`, the emitting node) |
| `timestamp` | `timestamp` when it is an RFC 3339 date-time with offset; otherwise omitted (see below) |
| `correlation_id` | `trace_id`; omitted when `trace_id` is empty, because the router replaces an empty value |
| `payload.audit_schema` | `"audit-event.v1"` |
| `payload.audit_type` | `event_type` (the taxonomy's required field for `governance.audit_event`) |
| `payload.audit_event` | the complete audit-event object, unchanged |

### Inverse

`audit_event = payload["audit_event"]`. From a routing-log row:
`json.loads(row["payload_json"])["audit_event"]`.

The kernel schema declares `timestamp` as `format: date-time` but does not assert
the format, and its n8n emitter passes a caller's timestamp through, so any string
is a valid kernel timestamp. events/v1 requires an RFC 3339 instant in the envelope,
so a kernel timestamp that is not one (no offset, a date alone, an empty string) is
not lifted: the router stamps its receive time, and the original value stays in
`payload.audit_event`. Every kernel-valid audit event therefore maps to a valid
events/v1 envelope.

The whole audit event travels in the payload because the routing log does not keep
`source` or the envelope `timestamp`. Carrying it whole makes the mapping lossless
for push consumers (webhook body) and pull consumers (routing log) alike, including
an empty `trace_id`. A kernel audit event holding a lone UTF-16 surrogate or a
non-finite number has no UTF-8 JSON form; the router refuses it with a 422 (see
"The envelope"). The lifted envelope fields let routing rules and the
correlation index work without opening the payload.

### What the schema enforces

Any envelope whose `payload.audit_schema` is `"audit-event.v1"` must be
`governance.audit_event` and carry `audit_type` and an `audit_event` that is a valid
kernel audit-event v1. JSON Schema cannot compare two fields, so the equalities
`audit_type == audit_event.event_type`, `source == audit_event.parent_id`,
`timestamp == audit_event.timestamp` (when lifted) and
`correlation_id == audit_event.trace_id` (when not empty) are the producer's
responsibility; the tests check them for the reference mapping.

`payload.audit_schema` is the discriminator. A `governance.audit_event` without it
is an ordinary governance audit event (the taxonomy requires only `audit_type`) and
gets no kernel checks.

## Formats

`format` keywords (`date-time`, `uuid`, `uri`) are annotations unless the validator
asserts formats. Timestamps in events/v1 also carry a `pattern`, so every validator
enforces RFC 3339 with an offset. The pattern ends in `$(?!\n)` so Python's `re`
(where `$` also matches before a final newline) and ECMA-262 validators agree. `contentSchema` on the JSON-text columns is an
annotation too; the tests decode those columns and check them explicitly.

## Consumer tests

Each consumer vendors `events-v1.schema.json`, pins its sha256, and validates what
it sends or reads against the copy. A change here then fails the consumer's own CI
until it re-vendors on purpose.
