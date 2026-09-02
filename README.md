# FlowOS

[![Python 3.13+](https://img.shields.io/badge/python-3.13%2B-blue)](https://www.python.org)
[![Ruff](https://img.shields.io/badge/ruff-ok-brightgreen)](https://docs.astral.sh/ruff)
[![mypy](https://img.shields.io/badge/mypy-strict-brightgreen)](https://mypy-lang.org)
[![coverage](https://img.shields.io/badge/coverage-98%25-brightgreen)](https://coverage.readthedocs.io)
[![CI](https://github.com/Yasser-Ameur-Dev/flow-os/actions/workflows/ci.yml/badge.svg)](https://github.com/Yasser-Ameur-Dev/flow-os/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-yellow.svg)](LICENSE)

> A production-grade, event-driven workflow automation platform — inspired by n8n,
> rebuilt from scratch with clean architecture, a compiled execution engine, and a
> first-class plugin SDK.

FlowOS lets you build and run automation workflows as visual DAGs: trigger nodes,
conditional branches, loops, and parallel execution — orchestrated by an asyncio engine
that compiles each workflow once and executes a validated plan, never raw JSON.

**This is not a clone of n8n.** The concepts are reimplemented with a focus on
maintainability, extensibility, performance, correctness, and testability.

## Why FlowOS

- **Clean Architecture, strictly enforced.** `domain/` is pure Python (stdlib only) —
  no framework imports. Business logic never depends on FastAPI, SQLAlchemy, Redis,
  or Pydantic. Dependencies point inward.
- **Event-driven engine.** The executor only publishes events to an internal event bus.
  Audit logs, WebSocket streams, metrics, and tracing are all decoupled subscribers.
- **Compiled execution.** A workflow is compiled once into a `CompiledExecutionPlan`
  (validated graph, topological order, parallel batches, resolved node types). The
  engine executes the plan — it never interprets raw workflow JSON at runtime.
- **First-class plugin SDK.** Every node is a plugin. The FlowOS SDK exposes
  `BaseNode`, `NodeContext`, and a full `NodeManifest`; plugins are discovered via
  Python entry points — third-party plugins require zero core modifications.
- **Bundled core nodes.** The default deployment ships `core.constant`,
  `core.delay`, `core.http.request` (with an SSRF guard), `core.template`,
  `core.condition`, `core.fail`, `core.noop`, `core.set`, `core.email.smtp`,
  `core.workflow.call`, and `core.wait`, which pauses a run until a person or a
  system resumes it, enough to build and run a real workflow from the editor
  immediately. Ten more nodes ship as declarative connectors (data, not code —
  see `docs/connectors.md`): Slack, Discord, Telegram, GitHub, GitLab,
  SendGrid, and Stripe.
- **Runs on its own.** Cron schedules with a per-schedule timezone, error
  workflows that start when a run fails, execution retention, and a worker
  service that scales separately from the API.
- **Decoupled queueing.** The engine depends only on a `JobQueue` port, backed by an
  in-memory queue for development and tests and an ARQ-backed queue on Redis in production.
- **Resilience built in.** Durable execution checkpoints let a run resume from its
  latest frontier after a worker crash or transient failure, alongside retry
  policies, timeouts, and cancellation.

## Architecture

FlowOS is built as a layered system with strict dependency rules: the domain layer
has no framework imports, the application layer speaks only to ports, and every
adapter is swappable.

```
┌────────────────────────────────────────────────────────────────────┐
│                          Presentation                             │
│        REST API · WebSockets · Webhooks · Management UI            │
└───────────────────────────────┬────────────────────────────────────┘
                                │
┌───────────────────────────────▼────────────────────────────────────┐
│                          Application                               │
│        workflow orchestration · plugin lifecycle · auth · RBAC      │
└───────────────────────┬───────────────────────┬────────────────────┘
                        │                       │
          ┌─────────────▼───────────┐  ┌────────▼─────────────────┐
          │         Domain          │  │         Ports             │
          │  workflow · nodes ·     │  │  JobQueue · Credentials · │
          │  graph · policies ·     │  │  PluginHost · Stores      │
          │  capabilities · RBAC    │  │                            │
          └─────────────▲───────────┘  └────────▲─────────────────┘
                        │                       │
┌───────────────────────▼───────────────────────▼────────────────────┐
│                        Infrastructure                               │
│   SQLAlchemy · Redis/ARQ · protocol transport · plugin hosts ·       │
│   discovery · rate limiting · security                              │
└────────────────────────────────────────────────────────────────────┘
```

## Tech stack

| Layer       | Technology                                                                 |
| ----------- | -------------------------------------------------------------------------- |
| Backend     | Python 3.13+ · FastAPI · asyncio · Pydantic v2                             |
| Queue       | ARQ-backed `JobQueue` on Redis (production); in-memory fallback (development) |
| Storage     | SQLAlchemy 2 + Alembic on PostgreSQL (production); SQLite/in-memory (development) |
| Auth        | JWT (PyJWT) · OAuth2 password flow · Argon2id hashing · Fernet secret encryption · RBAC |
| Observability | structlog (console/JSON) · Prometheus `/metrics` · OpenTelemetry (OTLP/HTTP) |
| Frontend    | React 19 · TypeScript · Vite · TailwindCSS · React Router · Zustand · React Flow graph editor · Monaco node configuration |
| Tooling     | uv · Ruff · mypy (strict) · pytest (95%+ coverage) · GitHub Actions         |

> Entries marked *planned* land in the phases tracked on [ROADMAP.md](ROADMAP.md);
> the current codebase is intentionally stdlib-first in the domain layer.

## Repository layout

```
flowos/
├── backend/        # Python service — domain, application, infrastructure, presentation
├── sdk/            # FlowOS SDK — plugin authoring package (zero core deps)
├── contracts/      # Language-neutral wire contracts for the plugin protocol
├── frontend/       # React + TypeScript graph editor and management UI
├── docs/           # architecture, database, SDK, engine, API, deployment, developer
├── examples/       # sample workflows, a reference plugin, and MiniGoogle/NotiFly/Pulse nodes
├── services/       # vendored services as git submodules (MiniGoogle search engine)
├── .github/        # GitHub Actions CI/CD
└── docker-compose.yml
```

## Implementation status

| Phase | Scope                                           | Status |
| ----- | ----------------------------------------------- | ------ |
| 0     | Repository, documentation, license, CI skeleton | ✅ Done |
| 1     | Tooling, lint, typing, testing, Docker          | ✅ Done |
| 2     | Domain: workflow, nodes, graph, policies, RBAC  | ✅ Done |
| 3     | Compiler, engine, expressions, scheduler, SDK   | ✅ Done |
| 4     | Persistence, queue, auth, observability         | ✅ Done |
| 5     | REST API, WebSockets, webhooks, audit, rate limit | ✅ Done |
| 6     | Frontend                                        | ✅ Done |
| 7     | Docs, examples, release                         | ✅ Done |
| 8     | Production hardening: schedules, wait and resume, error workflows, retention, OAuth2, worker service, durable cancel, sub-workflows, connectors | ✅ Done (0.2.0, 0.3.0) |

Tracked live in [ROADMAP.md](ROADMAP.md).

## Quick start

> Prerequisites: Python 3.13+, uv, Node.js 20+.

```bash
# 1. Clone and install backend + SDK
git clone --recurse-submodules https://github.com/Yasser-Ameur-Dev/flow-os.git
cd flow-os
uv sync --all-packages

# 2. Install and start the frontend (http://localhost:5173)
cd frontend
npm install
npm run dev

# 3. In a second terminal, start the API (http://localhost:8000)
make dev-api
```

The API is served at `http://localhost:8000` with interactive docs at
`http://localhost:8000/docs`. The API runs on in-memory adapters by default;
set `FLOWOS_ENV`, `FLOWOS_DATABASE_URL`, `FLOWOS_REDIS_URL`, and
`FLOWOS_SECRET_ENCRYPTION_KEY` (see
`.env.example`) or use `docker compose up --build` for the full PostgreSQL,
Redis, and production-infrastructure stack.

## Roadmap

The project is organized into phases that each land a coherent slice of the
platform — from repository skeleton through engine, persistence, API, and a
management UI. See [ROADMAP.md](ROADMAP.md) for the full plan and the current
implementation status table above.

## Documentation

Guides for the architecture, database schema, plugin SDK, execution engine,
API reference, deployment, and developer onboarding live under [`docs/`](docs/).
Start with [`docs/plugins.md`](docs/plugins.md) for the plugin architecture
(discovery, isolation, supervision, permissions, resource limits, credentials,
packaging), [`docs/failure-semantics.md`](docs/failure-semantics.md) for what
happens when things go wrong — retries, lost outcomes, and node effects — and
[`docs/observability.md`](docs/observability.md) for the identifier convention,
tracing, and metrics.

Writing a plugin:

```bash
flowforge plugin init ./my-plugin --namespace acme
cd my-plugin && pytest
```
Sample workflows, a reference plugin, and the MiniGoogle, NotiFly, and Pulse
integration nodes live under [`examples/`](examples/); see
[`docs/minigoogle.md`](docs/minigoogle.md),
[`docs/notifly.md`](docs/notifly.md), and
[`docs/pulse.md`](docs/pulse.md) for the integration guides. The live API
reference is served at `/docs` when the API is running.

## Contributing

Please read [CONTRIBUTING.md](CONTRIBUTING.md) before opening an issue or pull
request. All contributors are expected to follow the
[Code of Conduct](CODE_OF_CONDUCT.md).

## Security

Found a vulnerability? See [SECURITY.md](SECURITY.md) for our responsible
disclosure process. Do **not** open a public issue.

## License

Released under the [MIT License](LICENSE).
