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
| `MINIGOOGLE_URL` / `NOTIFLY_URL` / `PULSE_ADDR` | localhost | Operator-configured integration endpoints; also the only non-public hosts a workflow may target |
| `MINIGOOGLE_ALLOWED_HOSTS` / `NOTIFLY_ALLOWED_HOSTS` | — | Comma-separated extra hosts a workflow may point an integration node at |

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

`docker-compose.yml` runs PostgreSQL 17, Redis 7, and the API in production
mode:

```bash
make docker-up        # or: docker compose up --build -d
```

- PostgreSQL listens on `localhost:5432` (`flowos`/`flowos`/`flowos`).
- Redis listens on `localhost:6379`.
- The API is on `localhost:8000` with production infrastructure (SQL +
  ARQ-backed queue) and the worker running in-process.

Before first use, run migrations against the containerized database and seed an
admin:

```bash
uv run --package flowforge alembic upgrade head     # with FLOWOS_DATABASE_URL pointing at the stack
curl -X POST http://localhost:8000/auth/bootstrap -H 'Content-Type: application/json' \
  -d '{"email":"admin@example.com","password":"change-me"}'
```

Stop with `make docker-down`.

## Production deployment

FlowOS is a single stateless-ish API process backed by PostgreSQL and Redis;
scale by running more API replicas behind a load balancer.

1. **Provision PostgreSQL and Redis** (managed services work; the ARQ queue and
   repositories only need their URLs).
2. **Set the environment variables** from the table above, with strong
   generated secrets and `FLOWOS_ENV=production`.
3. **Run migrations**: `uv run --package flowforge alembic upgrade head`.
4. **Serve the API** with an ASGI server such as uvicorn behind a TLS-terminating
   proxy:
   ```bash
   uvicorn flowforge.presentation.main:app --host 0.0.0.0 --port 8000 --workers N
   ```
   The job worker runs inside the API lifespan, so no separate worker process
   is required; multiple replicas share the Redis-backed queue (at-least-once
   delivery).
5. **Seed the first account** with `POST /auth/bootstrap`, then create further
   users via `POST /auth/users` (requires `user.manage`).
6. **Terminate TLS** at the proxy and forward `/api` and `/ws` traffic.

### Health checks

- `GET /health/live` — process liveness (never depends on external services).
- `GET /health/ready` — readiness (dependencies are wired in as they are
  mandatory).
- `GET /metrics` — Prometheus scrape target.

Wire these into your orchestrator's probes, load balancer, and monitoring.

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
