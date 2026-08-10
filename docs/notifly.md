# NotiFly integration

[NotiFly](https://github.com/anomalyco/notifly) is a channel-agnostic
notification orchestration platform: templates, variables, retries, scheduling,
idempotency, and delivery tracking behind one REST API. FlowOS talks to it
through four workflow nodes.

FlowOS never embeds NotiFly: nodes issue HTTP calls to its REST API at run
time. The target is operator-configured rather than attacker-supplied, but the
`base_url` scheme is still validated to `http`/`https`.

## Architecture

```
┌────────────┐   REST (http://notifly:8000)     ┌──────────────┐
│  NotiFly    │ ◄────────────────────────────── │  FlowOS API  │
│  (FastAPI)  │   X-Notifly-Key, X-Correlation- │   (Python)   │
│  standalone │   ID, Idempotency-Key            │              │
└────────────┘                                  └──────┬───────┘
                                                       │ invokes
                                                  ┌─────▼─────┐
                                                  │  workflow │
                                                  │   nodes   │
                                                  └───────────┘
```

## Running NotiFly

### With Docker Compose (recommended)

```bash
cd services/notifly
docker compose up --build
curl http://localhost:8000/health/ready   # {"status":"ready", ...}
```

Or run any reachable NotiFly instance and point the backend at it with the
`NOTIFLY_URL` environment variable, or configure `base_url` per node.

### Running NotiFly as a local process

```bash
uv sync --extra dev
uv run alembic upgrade head
uv run uvicorn notifly.main:app --reload     # serves http://127.0.0.1:8000
```

## Installing the plugin

`flowos-notifly-nodes` is a uv workspace member, so it is installed
automatically by `uv sync` (and inside the Docker image). In a running
development environment:

```bash
uv sync --all-packages
# restart the backend so the entry-point registry picks up the new nodes
```

After a restart, `GET /nodes` lists the four `notifly.*` node types and they
appear in the editor palette.

## Authentication

Every node authenticates with the `X-Notifly-Key` header, whose value is a
NotiFly application API key. The key resolves in this order:

1. the injected `notifly.api_key` **credential** (see below) — the recommended
   path, since the value never appears in the workflow definition;
2. the `api_key` config key, which supports `{{ workflow.key }}` interpolation,
   so it is natural to source it from a run payload or a secret-injected
   upstream value.

All four nodes declare `required_credentials=("notifly.api_key",)`, so the
engine resolves a stored credential of that name before they run. The workflow
selects the stored credential with the `credential` config convention — a string
names the stored credential (`"credential": "notifly.api_key"`), or a mapping
names one per requirement. When no matching stored credential exists and no
`api_key` config is supplied, the node fails with a credential resolution error.

Set `correlation_id` on any node to have NotiFly echo it back, correlating
workflow runs with NotiFly audit trails. On `notifly.send`, `idempotency_key`
and `correlation_id` default to the FlowOS execution id, so retries and replays
of the same run are idempotent and traceable by default.

## Node reference

The base URL for every node resolves in this order: the node's `base_url`
config → the `NOTIFLY_URL` environment variable → `http://127.0.0.1:8000`.

### `notifly.send`

Sends a notification now (or schedules it) and returns its delivery status.

| Config | Type | Default | Description |
|--------|------|---------|-------------|
| `api_key` | string | credential | NotiFly application API key; falls back to the `notifly.api_key` credential when present. |
| `event` | string | — | Notification event, matching a NotiFly template event. |
| `recipients` | object | — | Per-channel addresses, e.g. `{"email": "a@example.com"}`. |
| `template_id` | string | — | Optional template UUID to render from. |
| `variables` | object | — | Variables rendered into template placeholders. |
| `scheduled_at` | string | — | Optional ISO-8601 timestamp; delivery is deferred. |
| `idempotency_key` | string | execution id | Optional; a replay returns the original send. |
| `correlation_id` | string | execution id | Optional correlation ID echoed back by NotiFly. |
| `base_url` | string | env/default | NotiFly base URL. |

Channel keys are validated to `email`, `slack`, `discord`, `teams`, `webhook`.
An idempotent replay (HTTP 200 instead of 201) succeeds and returns the
original notification.

Outputs: `notification` (full object), `deliveries` (per-channel list),
`notification_id`, `status`, `correlation_id`.

### `notifly.poll`

Polls a notification until it reaches a terminal status (`sent`, `partial`,
`failed`, `cancelled`) or a timeout elapses.

| Config | Type | Default | Description |
|--------|------|---------|-------------|
| `api_key` | string | — | NotiFly application API key. |
| `notification_id` | string | — | Notification UUID to poll. |
| `poll_interval_seconds` | number | `2` | Seconds between polls. |
| `max_wait_seconds` | number | `60` | Maximum seconds to keep polling. |
| `correlation_id` | string | — | Optional correlation ID echoed back by NotiFly. |
| `base_url` | string | env/default | NotiFly base URL. |

Outputs: `notification`, `deliveries`, `notification_id`, `status`,
`terminal` (`true` when the status is terminal). The node **never fails** on a
non-terminal status — branch on `terminal` downstream.

### `notifly.cancel`

Cancels a pending or scheduled notification.

| Config | Type | Default | Description |
|--------|------|---------|-------------|
| `api_key` | string | — | NotiFly application API key. |
| `notification_id` | string | — | Notification UUID to cancel. |
| `correlation_id` | string | — | Optional correlation ID echoed back by NotiFly. |
| `base_url` | string | env/default | NotiFly base URL. |

Outputs: `notification`, `deliveries`, `notification_id`, `status`.

### `notifly.preview`

Renders a template with the supplied variables, returning the per-channel
subject and body — useful for preview/approval flows before sending.

| Config | Type | Default | Description |
|--------|------|---------|-------------|
| `api_key` | string | — | NotiFly application API key. |
| `template_id` | string | — | Template UUID to render. |
| `variables` | object | — | Variables rendered into placeholders. |
| `correlation_id` | string | — | Optional correlation ID echoed back by NotiFly. |
| `base_url` | string | env/default | NotiFly base URL. |

Outputs: `channels` (object mapping channel → `{subject, body}`).

## Failure behavior

All nodes return `NodeResult.failure` when:

- a required config key is missing or malformed;
- NotiFly is unreachable or times out (10 s);
- NotiFly answers with a non-2xx status (the RFC 7807 `detail` is included);
- the response does not match the expected shape.

Failures participate in the normal engine retry/timeout policy.

## Sample workflows

`examples/workflows/notifly_notification.json` sends a welcome notification,
polls it to a terminal state, and reports the outcome:

```
payload (constant) ──→ send ({{ inputs.n1.* }}) ──→ await send (poll) ──→ report (template)
     │                                                    │                   │
     └─────────────────────────────────────────────────►  │   ┌─────────────┘
                                                           ▼   ▼
                                                        delivered (condition)
                                                            ↙        ↘
                                                        undelivered    done
                                                          (fail)      (noop)
```

`examples/workflows/pulse_notifly_alert.json` combines the Pulse and NotiFly
plugins: it creates a topic, publishes an event, consumes it back, and raises a
NotiFly notification per ingested event. It demonstrates three behaviors in
one workflow:

- the `notifly.send` node reads its key from the injected `notifly.api_key`
  credential (via `"credential": "notifly.api_key"`) instead of inlining it;
- `idempotency_key` and `correlation_id` default to the execution id, so
  replays of the same run are idempotent;
- Pulse messages default their `trace_id`/`correlation_id` to the execution id
  as well, correlating the broker log with the notification trail.

## Testing

```bash
uv run --package flowforge pytest examples/notifly_nodes/tests -q
```

The unit suite drives every node through `httpx.MockTransport`, so no NotiFly
instance is required. The environment-gated integration suite
(`test_notifly_integration.py`) skips unless a live NotiFly answers
`/health/ready`; it creates an application and template, then exercises
preview, send, idempotent replay, cancel, and poll end-to-end.

## Known limitations

- `notifly.send` renders no content locally — preview first with
  `notifly.preview` if the workflow must verify message content before sending.
- The notification status advances only when NotiFly's worker is running
  (scheduling, outbox relay, retries). A bare API process leaves notifications
  `pending`; poll may return `terminal: false` until the worker picks them up.
- The backend must be restarted after installing the plugin so the
  entry-point registry discovers the new node types.
- `docker compose` for NotiFly is not exercised in FlowOS CI; the NotiFly
  service is verified manually.
