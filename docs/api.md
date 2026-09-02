# API Reference

The FlowOS API is a FastAPI application. Interactive docs are served at
`/docs` (Swagger UI) when the API is running. All endpoints except health,
metrics, and the webhook trigger require a bearer token
(`Authorization: Bearer <token>`); a missing or invalid token answers `401`
with a `WWW-Authenticate: Bearer` header. Authorization failures answer `403`.

The `base_url` is `http://localhost:8000` in development (see the
[deployment guide](deployment.md)). All timestamps are UTC ISO-8601.

## Authentication

Roles: `viewer`, `operator`, `admin`. Permissions are granular strings; the
column below is the permission each endpoint enforces.

| Method | Path                      | Permission      | Notes                                  |
| ------ | ------------------------- | --------------- | -------------------------------------- |
| POST   | `/auth/token`             | public          | OAuth2 password flow (form-encoded)    |
| POST   | `/auth/login`             | public          | JSON login                             |
| POST   | `/auth/bootstrap`         | public          | Seed first account (admin); `409` once accounts exist |
| POST   | `/auth/users`             | `user.manage`   | Create a user                          |
| GET    | `/auth/users`             | `user.manage`   | List users                             |
| GET    | `/auth/me`                | any token       | Current account                        |

Login endpoints are rate-limited to 5 requests per 60 seconds per client IP;
over-budget requests answer `429` with a `Retry-After` header. Login attempts
(both outcomes) and permission denials are audited.

**`POST /auth/login`**

```json
{ "email": "admin@example.com", "password": "secret" }
```

```json
{ "token": "<jwt>", "token_type": "bearer", "user": { "id": "...", "email": "admin@example.com", "roles": ["admin"] } }
```

**`POST /auth/token`** — the same exchange over `application/x-www-form-urlencoded`
with `username`/`password`, returning `{ "access_token", "token_type" }`, for
the interactive docs and standard OAuth2 clients.

**`POST /auth/bootstrap`** — `{ "email", "password" }` (password ≥ 8 chars).
Succeeds only while the deployment has no accounts; afterwards answers `409`.

## Workflows

| Method | Path                      | Permission       | Notes |
| ------ | ------------------------- | ---------------- | ----- |
| GET    | `/workflows`              | `workflow.read`  | List summaries, in insertion order; `?limit=` (`1–500`, default `100`) and `?offset=` page the result |
| POST   | `/workflows`              | `workflow.write` | Create (201) |
| GET    | `/workflows/{id}`         | `workflow.read`  | Full definition |
| PUT    | `/workflows/{id}`         | `workflow.write` | Replace; id preserved, version incremented |
| DELETE | `/workflows/{id}`         | `workflow.delete`| (204) |
| GET    | `/workflows/{id}/executions` | `execution.read` | Executions of this workflow |

A workflow definition:

```json
{
  "name": "Order gate",
  "description": "Confirms large orders and rejects small ones.",
  "nodes": [
    { "id": "n1", "node_type": "core.constant", "name": "seed", "config": { "value": { "amount": 120, "name": "World" } } },
    { "id": "n2", "node_type": "core.delay", "name": "pace", "config": { "seconds": 1 } },
    { "id": "n3", "node_type": "core.template", "name": "greeting", "config": { "template": "Hello, $name - $workflow.user!" } },
    { "id": "n4", "node_type": "core.condition", "name": "gate", "config": { "expression": "input.amount >= 100" } },
    { "id": "n5", "node_type": "core.template", "name": "confirm", "config": { "template": "Thanks, $workflow.user - your order of $amount is confirmed." } },
    { "id": "n6", "node_type": "core.fail", "name": "reject", "config": { "message": "Order too small." } }
  ],
  "edges": [
    { "id": "e1", "source": "n1", "target": "n2" },
    { "id": "e2", "source": "n2", "target": "n3" },
    { "id": "e3", "source": "n2", "target": "n4" },
    { "id": "e4", "source": "n4", "target": "n5", "condition": "output.result == true" },
    { "id": "e5", "source": "n4", "target": "n6", "condition": "output.result == false" },
    { "id": "e6", "source": "n1", "target": "n5", "data_key": "amount" }
  ],
  "webhook_secret": "optional-shared-secret",
  "error_workflow_id": "optional-uuid-of-another-workflow"
}
```

Edge fields: `condition` is an expression evaluated against the source's output
(`output`) and the run payload (`workflow`); `data_key` routes a single output
field to the target. Validation failures answer `422` with a structured detail
list (`severity`, `code`, `message`, `node_id`, `edge_id`). The response never
contains `webhook_secret`; it reports `webhook_enabled` instead.

`error_workflow_id` names a workflow to start automatically whenever a run of
*this* workflow fails (see [error workflows](engine.md#error-workflows)). It
must reference an existing workflow and must not be the workflow's own id;
either violation answers `422`. Omitting it on `PUT` clears it, the same null
semantics as every other optional field on the replacement payload — the
caller must resend the current value to keep it.

## Executions

| Method | Path                      | Permission      | Notes |
| ------ | ------------------------- | --------------- | ----- |
| GET    | `/executions`             | `execution.read`| List, newest first; optional `?workflow_id=` and `?parent_execution_id=` filters; `?limit=` (`1–500`, default `100`) and `?offset=` page the (already newest-first) result |
| GET    | `/executions/{execution_id}` | `execution.read` | Latest snapshot |
| POST   | `/executions/{execution_id}/cancel` | `workflow.execute` | Durably request cancellation (202) |
| POST   | `/executions/{execution_id}/resume` | `workflow.execute` | Resume a `paused` run with a decision payload (202) |
| GET    | `/executions/{execution_id}/resume` | none (resume token) | Render an HTML resume form for a caller without a platform login |

A snapshot:

```json
{
  "execution_id": "...",
  "workflow_id": "...",
  "status": "succeeded",
  "started_at": "2026-01-01T00:00:00Z",
  "finished_at": "2026-01-01T00:00:05Z",
  "error": null,
  "resume_token": null,
  "resume_url": null,
  "resume_form_url": null,
  "parent_execution_id": null
}
```

`status` is one of `pending | running | paused | succeeded | failed |
cancelled`. `error` is `{ "kind", "message", "node_id", "attempt" }` where
`kind` is `configuration | timeout | retry_exhausted | runtime | cancelled`.

`parent_execution_id` is set when this run was started as a sub-workflow by
another run's `core.workflow.call` node (see [engine
docs](engine.md#sub-workflows)); `null` for a top-level run.
`?parent_execution_id=` on `GET /executions` lists a workflow call's children.

`resume_token`, `resume_url`, and `resume_form_url` are populated only while
`status` is `paused` *and* the caller holds `workflow.execute` — a read-only
`execution.read` viewer never sees the token. `resume_token` is the
single-use bearer credential a caller without a platform login presents to
`POST /executions/{execution_id}/resume` (see below); `resume_url` is that
same route's absolute URL for convenience, and `resume_form_url` is the
`GET` route's URL with the token already attached as a query parameter — the
one link an operator needs to open the resume form. All three go back to
`null` the moment the run leaves `paused` — resumed, timed out, or cancelled
— so a captured token cannot be replayed.

### Cancelling a run

`POST /executions/{execution_id}/cancel` on a `pending` or `running`
execution returns `202` once the request is durably recorded on the
execution's own row, whether or not any worker is currently running it: a
queued job is cancelled the moment it is next claimed, and a job whose worker
died is cancelled on redelivery instead of running again. A worker that
happens to be running the job right now is also asked to stop cooperatively
as a fast path, but the response does not depend on that succeeding. It is an
acceptance, not a completion: a node already running finishes its current
attempt, and a run that was already finishing may still complete.

On a `paused` execution the same route answers `202` directly, with no
worker involved at all (see [failure semantics](failure-semantics.md#cancelling-a-paused-run-needs-no-worker)).

`404` means no such execution. `409` means the execution has already reached
a terminal status. See
[failure semantics: cancelling a run](failure-semantics.md#cancelling-a-run)
for the exact points the flag is checked and its bound.

### Resuming a paused run

A `core.wait` node pauses a run — see [the engine guide](engine.md#pause-and-resume).
`POST /executions/{execution_id}/resume` with body `{ "payload": { ... } }`
(defaults to `{}`) delivers `payload` as that node's output and continues the
run. Response:

```json
{ "execution_id": "...", "job_id": "..." }
```

`404` means no such execution. `409` (`{ "code": "not_paused", "message":
"..." }`) means the execution's stored status is not `paused` right now —
still running, already finished, or already resumed. A second resume of an
already-resumed run gets the same `409`; see
[failure semantics: pause and resume](failure-semantics.md#pause-and-resume)
for the exact race this check does and does not close.

**Resuming without a platform login.** The route accepts either the usual
`Authorization: Bearer` JWT (`workflow.execute`, same as above) or, with no
`Authorization` header at all, the header `X-FlowOS-Resume-Token` carrying
the execution's `resume_token` (see the snapshot fields above). This lets an
operator who approves or rejects a wait — an email link, a Slack button —
resume the run without ever holding platform credentials, mirroring n8n's
Wait node. A wrong or missing token on this path is `401`; the path is rate
limited by client IP with the same budget as `POST /webhooks/{workflow_id}`.
The token is single-use: it is cleared the moment the row leaves `paused`, so
a second presentation of the same token — resumed, timed out, or cancelled —
also gets `401`.

**Wait deadlines.** `core.wait`'s `timeout_seconds` config (default `null`,
unlimited) bounds how long a pause may sit unanswered; see
[the engine guide](engine.md#pause-and-resume) for `on_timeout`'s two
policies and [failure semantics](failure-semantics.md#pause-and-resume) for
what a timeout resume looks like on the wire (a `job.failed` or
`job.succeeded` event with `trigger: "timeout"`, same as any other resume).

**Resume modes.** `core.wait`'s config gains `mode`
(`"webhook" | "form" | "interval" | "at"`, default `"webhook"`), n8n's four
Wait modes without a new mechanism — see
[the engine guide](engine.md#the-four-resume-modes) for the full contract.
`"webhook"` and `"form"` are this section and the next one, unchanged.
`"interval"` requires `timeout_seconds` and always resumes itself when it
elapses (`on_timeout` is ignored). `"at"` requires `resume_at` (an ISO 8601
datetime with a UTC offset, and in the future when the run pauses) instead of
`timeout_seconds`; `resume_deadline` on the execution snapshot is `resume_at`
itself. Both auto-resume with an empty payload — `output: {}` — exactly like
`on_timeout: "continue"`, though a caller holding the resume token may still
resume either one earlier, same as any other pause.

### Resuming with a form

`core.wait`'s config gains an optional `form`:

```json
{
  "form": {
    "title": "Approve this run?",
    "fields": [
      { "key": "decision", "label": "Decision", "type": "select",
        "required": true, "options": ["approve", "reject"] },
      { "key": "notes", "label": "Notes", "type": "textarea", "required": false }
    ]
  }
}
```

`type` is one of `text | textarea | number | boolean | select`; `key` must be
a unique identifier among the form's fields — it becomes both the HTML
field's name and the resume payload's key. `GET
/executions/{execution_id}/resume?token=<resume token>` renders this as a
self-contained HTML page — no external assets, the workflow's name, the wait
node's `reason`, and one input per field — for a caller without a platform
login to open directly, mirroring n8n's Wait node "form submitted" resume
mode. A node with no `form` configured renders a bare Continue button
instead. The token, execution-not-found, and not-paused checks are identical
to the `POST` token path below, including the shared rate-limit budget; each
failure renders a plain HTML page rather than a JSON error, since this route
has no JSON caller.

The rendered form posts back to `POST /executions/{execution_id}/resume` as
`application/x-www-form-urlencoded`, with `token` carried as a hidden field
instead of the `X-FlowOS-Resume-Token` header. The route accepts this
alongside its existing JSON contract — a JSON client's request and response
are unaffected. Each posted value is coerced per its field's `type` (`number`
to a float, `boolean` to whether the checkbox's field name was present at
all in the post, since an unchecked HTML checkbox submits nothing) before
becoming the resume payload, exactly as if a JSON client had posted it
directly. A required field left blank, or a `number` field that does not
parse, re-renders the form with the entered values preserved and a `422`
instead of resuming. A successful form submission answers a plain HTML
"thanks" page (`200`) instead of the JSON body.

## Runs

| Method | Path                      | Permission        | Notes |
| ------ | ------------------------- | ----------------- | ----- |
| POST   | `/workflows/{workflow_id}/runs` | `workflow.execute` | Queue a manual run (202) |

Body: `{ "payload": { ... } }` (defaults to `{}`). The payload is exposed to
nodes and expressions as `workflow`. To continue an existing execution from its
latest checkpoint instead of starting fresh, pass `"resume_from": "<execution
id>"`. The original run's payload is restored from the checkpoint, so any
`payload` sent with `resume_from` is ignored, and the response's
`execution_id` is the resumed execution. Response:

```json
{ "job_id": "…", "workflow_id": "…", "execution_id": "…", "status": "queued" }
```

## Schedules

| Method | Path                                   | Permission        | Notes |
| ------ | --------------------------------------- | ----------------- | ----- |
| GET    | `/workflows/{workflow_id}/schedules`    | `workflow.read`   | List schedules attached to a workflow |
| POST   | `/workflows/{workflow_id}/schedules`    | `workflow.write`  | Attach a new cron schedule (201) |
| GET    | `/schedules/{schedule_id}`              | `workflow.read`   | Fetch one schedule |
| PUT    | `/schedules/{schedule_id}`              | `workflow.write`  | Replace a schedule's definition |
| DELETE | `/schedules/{schedule_id}`              | `workflow.write`  | (204) |

A schedule attaches a cron expression to a workflow so runs start on their own:
a background dispatcher polls for schedules whose `next_run_at` has passed and
submits a job for each, with `trigger` set to `"cron"`. Body:

```json
{ "cron": "*/5 * * * *", "timezone": "UTC", "enabled": true, "payload": {} }
```

`timezone` is an IANA zone name (default `UTC`); the cron fields are evaluated
in that zone, including across daylight-saving transitions. `payload` is
merged into every job this schedule submits, together with `schedule_id` and
`scheduled_for` (the ISO timestamp of the occurrence that fired). An invalid
cron expression or timezone answers `422` with the parse error as the message.

Response (`ScheduleRead`) adds `id`, `workflow_id`, `next_run_at`,
`last_run_at`, `last_error`, `last_failure_at`, `created_at`, and `updated_at`
to the request body's fields. `next_run_at` is recomputed whenever a schedule
is created or updated while `enabled`, and cleared to `null` when disabled.
Missed-fire policy: a schedule that falls due fires once per dispatcher poll
no matter how many occurrences were missed while nothing was polling it — a
dispatcher that was down for an hour fires the schedule once on its next
poll, not once per missed occurrence. Several dispatcher replicas can poll
the same store concurrently; each due schedule is claimed by exactly one of
them.

If a fire's job submission fails (a misconfigured workflow, a queue outage),
the schedule's own `next_run_at` has already advanced by the time the failure
happens, so the failure is recorded on the schedule rather than only logged:
`last_error` holds the failure message (truncated to 500 characters, and
built only from the exception, never from the schedule's payload, so a
credential in the payload cannot leak into it) and `last_failure_at` records
when. The next fire that submits successfully clears `last_error`, but
`last_failure_at` is left in place as the schedule's history of ever having
failed.

## Webhooks

| Method | Path                      | Permission | Notes |
| ------ | ------------------------- | ---------- | ----- |
| POST   | `/webhooks/{workflow_id}` | public     | Start a webhook-enabled workflow (202) |

The request body becomes the run payload. Authentication is the
`X-FlowOS-Webhook-Secret` header (legacy `X-FlowForge-Webhook-Secret` still
accepted), compared in constant time. Unknown ids and workflows without a
secret both answer `404` so the endpoint does not leak which ids exist; a wrong
secret answers `401`. Rate-limited to 10 requests per 60 seconds per IP.
Accepted and rejected attempts are audited. Response is the same `RunRead` as
manual runs.

## Credentials

| Method | Path                      | Permission       | Notes |
| ------ | ------------------------- | ---------------- | ----- |
| GET    | `/credentials`            | `credential.read`| List summaries (no secret values) |
| POST   | `/credentials`            | `credential.write` | Store (201) |
| GET    | `/credentials/{id}`       | `credential.read`| Masked payload |
| DELETE | `/credentials/{id}`       | `credential.write` | (204) |

`POST /credentials`:

```json
{ "name": "stripe", "credential_type": "api_key", "payload": { "key": "sk_live_…" } }
```

`credential_type` is one of
`api_key | bearer | basic | oauth2_client_credentials | oauth2_authorization_code`.
Every response returns the payload **masked** (values replaced with `***`);
plaintext is accepted only on create. `CredentialRead` also carries a
`connected: bool | null` field, meaningful only for
`oauth2_authorization_code` credentials (`null` for every other type).

`oauth2_client_credentials` implements the RFC 6749 client-credentials grant.
Its payload:

```json
{
  "name": "stripe-oauth",
  "credential_type": "oauth2_client_credentials",
  "payload": {
    "token_url": "https://auth.example.com/token",
    "client_id": "id123",
    "client_secret": "sh#-secret",
    "scope": "read write",
    "audience": "https://api.example.com"
  }
}
```

`token_url`, `client_id`, and `client_secret` are required; `scope` (space
separated) and `audience` are optional. `token_url` must be `http` or `https`
and passes the same SSRF guard as `core.http.request`. At resolution time the
node receives the stored payload minus `client_secret`, plus `access_token`
and `token_type` obtained by exchanging the client id/secret for a token.

### OAuth2 authorization-code grant

`oauth2_authorization_code` implements the RFC 6749 authorization-code grant
with PKCE (RFC 7636) — the browser-redirect flow n8n uses by default for
Google/Slack/Microsoft/GitHub-style integrations. Create it with the
provider's endpoints and app credentials; no tokens yet:

```json
{
  "name": "google-drive",
  "credential_type": "oauth2_authorization_code",
  "payload": {
    "authorization_url": "https://accounts.example.com/o/authorize",
    "token_url": "https://accounts.example.com/o/token",
    "client_id": "id123",
    "client_secret": "sh#-secret",
    "scope": "drive.readonly"
  }
}
```

| Method | Path                                       | Auth        | Notes |
| ------ | ------------------------------------------- | ----------- | ----- |
| POST   | `/credentials/{id}/oauth2/authorize`        | `credential.write` | `{"authorization_url": "..."}` to send the browser to |
| GET    | `/oauth2/callback?code=&state=`             | none (public) | Provider's redirect target |

Connect flow: the operator calls `POST /credentials/{id}/oauth2/authorize`,
which mints a one-time `state` and a PKCE `code_verifier`/`code_challenge`
pair and returns the provider's authorization URL (`response_type=code`,
`client_id`, `redirect_uri`, `scope`, `state`, `code_challenge`,
`code_challenge_method=S256`). The browser is sent there, the user logs in
and approves, and the provider redirects to
`<FLOWOS_PUBLIC_URL>/oauth2/callback?code=...&state=...`. The callback
exchanges `code` for `access_token`/`refresh_token`/`expires_in` (the same
Basic client authentication as the client-credentials grant), stores them on
the credential, and redirects the browser to
`<FLOWOS_PUBLIC_URL>/credentials?connected=<credential_id>`. If the provider
sends `?error=...` instead of a code, the callback redirects to
`<FLOWOS_PUBLIC_URL>/credentials?error=<error>` rather than failing. The
pending `state` store is in-process with a 10-minute TTL; a multi-worker
deployment needs a shared store instead.

At node-resolution time, a connected credential whose `access_token` is at or
near `expires_at` is refreshed transparently via the stored `refresh_token`;
one that was never connected raises a resolution error naming the credential.

## Node registry

| Method | Path                      | Permission  | Notes |
| ------ | ------------------------- | ----------- | ----- |
| GET    | `/nodes`                  | `system.read` | All registered node types and manifests |
| GET    | `/nodes/{node_type}`      | `system.read` | One manifest (404 if unknown) |

A manifest: `node_type`, `display_name`, `description`, `category`, `icon`,
`version`, `input_keys`, `output_keys`, `config_schema`.

Beyond the reference nodes in the example above, the bundled set includes
`core.set` (assembles a mapping of fields, rendering `$name`/`$path.to.value`
references against upstream inputs the same way `core.template` does, and
optionally layering the result over those inputs) and `core.email.smtp`
(sends an email over SMTP, authenticated by a stored `basic` credential).
`core.http.request` additionally accepts a
`config["credential"]` reference (`api_key`, `bearer`, `basic`, or
`oauth2_client_credentials`) to authenticate the request.

Ten more node types are generated from the declarative connector definitions
under `backend/src/flowforge/connectors/` (see [connectors.md](connectors.md)
for the JSON format): `slack.send_message`, `slack.conversations_list`,
`discord.execute_webhook`, `telegram.send_message`, `github.create_issue`,
`github.create_issue_comment`, `github.get_repository`,
`gitlab.create_issue`, `sendgrid.mail_send`, `stripe.retrieve_customer`, and
`stripe.create_customer`. Each shows up in `GET /nodes` like any other node
type.

## Plugins

| Method | Path                        | Permission    | Notes |
| ------ | --------------------------- | ------------- | ----- |
| GET    | `/plugins`                  | `system.read` | Every discovered plugin, with lifecycle state and capabilities |
| GET    | `/plugins/{capability_id}`  | `system.read` | One plugin by the capability id it publishes (404 if unknown) |

A plugin entry: `plugin_id`, `capability_id`, `display_name`, `distribution`,
`version`, `description`, `runtime`, `status` (the plugin's
`PluginState.status` value), `healthy` (can currently accept work *and* is
bound to a node type), `bound` (its capability won the node-type registration
— a `ready` plugin can still be unbound if it lost a conflict), `error`,
`discovered_at`, `initialized_at`, `ready_at`, `stopped_at`, `finished_at`,
`active_executions`, `restart_count`, `consecutive_failures`,
`last_crash_at`, `restart_at`, `permissions` (declared, for operator review —
only `credentials` is actually enforced), `limits` (each `{ "limit", "value",
"enforcement", "detail" }`, reported with enforcement status so a recorded
limit is never mistaken for an applied one), and `nodes` (each `{
"node_type", "display_name", "description", "category", "version",
"required_credentials", "effect" }`).

Per-execution counts, failure counts, and latencies are exported as
Prometheus metrics (`flowos_plugin_executions_total`,
`flowos_plugin_execution_duration_seconds`) rather than duplicated here.

## Audit

| Method | Path                      | Permission  | Notes |
| ------ | ------------------------- | ----------- | ----- |
| GET    | `/audit`                  | `audit.read`| List, newest first |

Query params: `action`, `actor_id`, `resource_type` filters, and
`limit` (`1–500`, default `100`). Each entry carries `audit_id`, `actor_id`,
`action`, `resource_type`, `resource_id`, `outcome` (`success | denied |
failure`), `detail`, `created_at`.

## Health and observability

| Method | Path       | Notes |
| ------ | ---------- | ----- |
| GET    | `/health/live`  | `{ "status": "ok" }` — process liveness, no dependencies |
| GET    | `/health/ready` | `{ "status": "ready" }` — readiness |
| GET    | `/metrics`      | Prometheus text exposition format (not in the OpenAPI schema) |

## WebSocket stream

Connect to `ws://host:port/ws/executions/{execution_id}`. Browsers cannot set
headers on a WebSocket, so the bearer token is accepted either as an
`Authorization: Bearer` header or as a `token` query parameter. The connection
requires `execution.read`; unauthorized connections are closed with code `1008`
after an error frame.

Frame types:

- `{ "type": "snapshot", "state": { ... } }` — first frame, the current
  execution snapshot (same shape as the REST execution read).
- `{ "type": "event", "event": { "kind", "execution_id", "workflow_id",
  "timestamp", "node_id", "attempt", "error", "output", "delivery_id",
  "schedule_sequence" } }` — subsequent lifecycle events as they are
  published. `delivery_id` names the run that published the event, one per
  claim of the job; `schedule_sequence` is dense and increasing within a
  delivery and nowhere wider, because at-least-once redelivery can put two
  live publishers on one execution. Address an event by `event_id`, or order
  one publisher's stream by `(delivery_id, schedule_sequence)`; see
  [failure semantics §9](failure-semantics.md).
- `{ "type": "error", "message": "..." }` — sent before closing on protocol or
  authorization failures.

The server closes with code `1000` once the execution reaches a terminal
status, or immediately if it is already terminal at connect time.

## Error conventions

- `422` — validation failures, with a structured `detail` list where applicable.
- `401` — missing/invalid bearer token or webhook secret.
- `403` — authenticated but missing the required permission.
- `404` — unknown resources (webhook unknown ids answer `404` by design).
- `409` — bootstrap already complete; a workflow edit against a stale version;
  a cancellation no worker here can act on.
- `429` — rate limit exceeded, with `Retry-After`.
