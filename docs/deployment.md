# Deployment Guide

This guide covers running FlowOS locally and deploying the production stack.
The default is to run the API with in-memory adapters; the production stack
adds PostgreSQL and Redis.

## Configuration

All settings are read from `FLOWOS_*` environment variables (legacy
`FLOWFORGE_*` names are honored as a fallback). Copy `.env.example` to `.env`
and adjust:

| Variable                       | Default               | Purpose                                                            |
| ------------------------------ | --------------------- | ------------------------------------------------------------------ |
| `FLOWOS_ENV`                   | `development`         | Anything other than `development` selects the SQL + Redis adapters |
| `FLOWOS_DATABASE_URL`          | —                     | Async SQLAlchemy URL (`postgresql+asyncpg://…`; `sqlite+aiosqlite://…` for local SQL) |
| `FLOWOS_REDIS_URL`             | —                     | `redis://…` backing the ARQ job queue                              |
| `FLOWOS_TOKEN_SECRET`          | dev default           | HMAC signing secret for JWTs; **generate a strong value in production** |
| `FLOWOS_SECRET_ENCRYPTION_KEY` | —                     | Base64 Fernet key for credential encryption at rest; **required outside development** |
| `FLOWOS_LOG_LEVEL`             | `INFO`                | Root log level                                                     |
| `FLOWOS_LOG_FORMAT`            | `console`             | `console` (pretty) or `json` (structured lines)                    |
| `FLOWOS_OTEL_ENDPOINT`         | —                     | OTLP/HTTP collector endpoint; unset = tracing no-op                |
| `FLOWOS_OTEL_SERVICE_NAME`     | `flowos-api`          | Service name in exported trace resources                           |
| `FLOWOS_PLUGIN_DIRECTORIES`    | — (unrestricted)      | `os.pathsep`-separated directories to restrict plugin discovery to; unset means every installed capability plugin is discovered |
| `FLOWOS_START_WORKER`          | `true`                | Whether this process also runs the job worker in its lifespan; set `false` on the API when a separate `flowforge worker` process (or the compose `worker` service) polls the queue instead |
| `FLOWOS_EXECUTION_RETENTION_DAYS` | `30`               | Terminal executions older than this many days are pruned; `0` disables age-based pruning |
| `FLOWOS_EXECUTION_RETENTION_MAX`  | `10000`            | Terminal executions beyond this many (oldest first) are pruned; `0` disables count-based pruning |
| `MINIGOOGLE_URL` / `NOTIFLY_URL` / `PULSE_ADDR` | localhost | Operator-configured integration endpoints; also the only non-public hosts a workflow may target |
| `MINIGOOGLE_ALLOWED_HOSTS` / `NOTIFLY_ALLOWED_HOSTS` | — | Comma-separated extra hosts a workflow may point an integration node at |
| `FLOWOS_SMTP_ALLOWED_HOSTS`   | —                     | Comma-separated extra hosts `core.email.smtp` may target despite being private/loopback |

Generate secrets:

```bash
python -c "import secrets; print(secrets.token_urlsafe(64))"        # token secret
python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"  # encryption key
```

## Local development (no database)

```bash
uv sync --all-packages            # backend + sdk + contracts
uv run --package flowforge uvicorn flowforge.presentation.main:app --reload --host 0.0.0.0 --port 8000
```

The API runs on in-memory adapters (data is lost on restart). Interactive docs
at `http://localhost:8000/docs`. Seed the first account with
`POST /auth/bootstrap`.

The frontend runs in a separate terminal:

```bash
cd frontend
npm install
npm run dev                      # http://localhost:5173 by default
```

## Docker Compose (full stack)

`docker-compose.yml` is the whole install: PostgreSQL 17, Redis 7, the API,
and a separate `worker` service, all from the same image. One command brings
the stack up — migrations run automatically, inside the `api` container's
startup command (`alembic upgrade head`, idempotent, safe on every restart):

```bash
docker compose up -d        # or: make docker-up
```

- PostgreSQL listens on `localhost:5432` (`flowos`/`flowos`/`flowos`) and
  reports healthy once `pg_isready` succeeds.
- Redis listens on `localhost:6379` and reports healthy once `redis-cli ping`
  succeeds.
- The API is on `localhost:8000` with production infrastructure (SQL +
  ARQ-backed queue); its own healthcheck polls `/health/ready`.
- The `worker` service runs `flowforge worker` — the same composition root as
  the API, minus the HTTP surface — and does **not** run migrations; only the
  `api` container's command does. The API sets `FLOWOS_START_WORKER=false` so
  jobs are dispatched by the `worker` service exactly once, not by both.

Seed the first admin once the stack is up:

```bash
curl -X POST http://localhost:8000/auth/bootstrap -H 'Content-Type: application/json' \
  -d '{"email":"admin@example.com","password":"change-me"}'
```

A plain `curl` is fine here: `/auth/bootstrap` only ever succeeds once (while
the deployment has no accounts), so there is no privileged setup step to
protect beyond that.

Scale the worker independently of the API — this is the whole point of
splitting it out:

```bash
docker compose up -d --scale worker=3
```

Stop with `make docker-down`.

## Production deployment

FlowOS splits into two roles behind the same image: the **API**, which serves
HTTP and does not dispatch jobs when `FLOWOS_START_WORKER=false`, and the
**worker**, which polls the Redis-backed queue and scales independently.
Both are stateless and share PostgreSQL and Redis.

1. **Provision PostgreSQL and Redis** (managed services work; the ARQ queue and
   repositories only need their URLs).
2. **Set the environment variables** from the table above, with strong
   generated secrets and `FLOWOS_ENV=production`.
3. **Migrations run automatically** in the API image's startup command
   (`alembic upgrade head`, idempotent). No manual migration step is needed;
   run it by hand only if you are not using the shipped image.
4. **Serve the API** with an ASGI server such as uvicorn behind a
   TLS-terminating proxy, with `FLOWOS_START_WORKER=false`:
   ```bash
   uvicorn flowforge.presentation.main:app --host 0.0.0.0 --port 8000 --workers N
   ```
5. **Run one or more worker processes** separately, scaled to the queue's
   depth rather than to HTTP traffic:
   ```bash
   flowforge worker
   ```
   Every replica (API or worker) shares the same Redis-backed queue
   (at-least-once delivery), so workers scale independently of API replicas.
6. **Seed the first account** with `POST /auth/bootstrap`, then create further
   users via `POST /auth/users` (requires `user.manage`).
7. **Terminate TLS** at the proxy and forward `/api` and `/ws` traffic.

### Health checks

| Endpoint          | Kind      | What it checks                                                                 |
| ----------------- | --------- | ------------------------------------------------------------------------------ |
| `GET /health/live`  | Liveness  | The process is running and responding; never depends on external services.   |
| `GET /health/ready` | Readiness | Every probe registered on the app (in production: `SELECT 1` against PostgreSQL, `PING` against Redis). Returns `200 {"status": "ready", "checks": {...}}` when all pass, `503 {"status": "not_ready", "checks": {...}}` naming the failing check otherwise. In development (in-memory adapters, no probes registered) it is always `200` with an empty `checks` object. |
| `GET /metrics`      | —         | Prometheus scrape target.                                                     |

Wire liveness into your orchestrator's restart policy and readiness into its
load-balancer/rollout gate — a pod that fails `/health/ready` should stop
receiving traffic, not be killed.

## Observability

- **Logs** — set `FLOWOS_LOG_FORMAT=json` in production and ship stdout lines
  to your aggregator. All loggers (including uvicorn) share the structured
  pipeline.
- **Metrics** — scrape `/metrics` with Prometheus; `{id}` collapses UUID path
  segments so cardinality stays bounded.
- **Plugins** — `GET /plugins` reports every discovered plugin, its version,
  the node types it provides, and whether it is ready *and* bound. Alert on a
  plugin in `failed`, and on a rising
  `flowos_plugin_executions_total{outcome="errored"}`. Untrusted plugin code
  should be hosted out of process **and** confined at the deployment layer —
  the process boundary bounds node dispatch, not the operating system. See
  [`docs/plugins.md`](plugins.md).
- **Traces** — set `FLOWOS_OTEL_ENDPOINT` (or `OTEL_EXPORTER_OTLP_ENDPOINT`) to
  export HTTP server spans via OTLP; unset means no-op tracing.

## Operational notes

- **At-least-once execution.** A job claimed but never acknowledged (or whose
  visibility window expires) becomes claimable again. Design nodes to be safe
  under redelivery. The queue *bounds* duplication; it does not prevent it, so
  safety against repetition comes from node idempotency (see
  `docs/failure-semantics.md`).
- **A claim is fenced by a lease.** Every claim mints a token, and `ack`/`nack`
  are honoured only while it is current. A worker that stalls past its
  visibility window loses the job to whoever claims it next and has its late
  acknowledgment refused, so it cannot delete a job another worker is running.
- **Watch `job.lease_lost`.** It means a worker finished a job whose window had
  already elapsed — the execution ran twice. A steady trickle usually means
  `visibility_seconds` is shorter than the work it covers; raise it, or shorten
  the work.
- **Webhooks are public** and rate-limited per client IP (10 req/60 s). Use a
  strong `webhook_secret`; the workflow answers `404` for unknown/non-webhook
  ids and `401` on a wrong secret.
- **Credentials are encrypted at rest** with the Fernet key. Losing the key
  makes stored credential payloads undecryptable (fail-closed), so back it up
  and rotate deliberately.
