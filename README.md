# FlowForge

> A production-grade, event-driven workflow automation platform — inspired by n8n,
> rebuilt from scratch with clean architecture, a compiled execution engine, and a
> first-class plugin SDK.

FlowForge lets you build and run automation workflows as visual DAGs: trigger nodes,
conditional branches, loops, and parallel execution — orchestrated by an asyncio engine
that compiles each workflow once and executes a validated plan, never raw JSON.

**This is not a clone of n8n.** The concepts are reimplemented with a focus on
maintainability, extensibility, performance, correctness, and testability.

## Why FlowForge

- **Clean Architecture, strictly enforced.** `domain/` is pure Python (stdlib only) —
  no framework imports. Business logic never depends on FastAPI, SQLAlchemy, Redis,
  or Pydantic. Dependencies point inward.
- **Event-driven engine.** The executor only publishes events to an internal event bus.
  Audit logs, WebSocket streams, metrics, and tracing are all decoupled subscribers.
- **Compiled execution.** A workflow is compiled once into a `CompiledExecutionPlan`
  (validated graph, topological order, parallel batches, resolved node types). The
  engine executes the plan — it never interprets raw workflow JSON at runtime.
- **First-class plugin SDK.** Every node is a plugin. `flowforge-sdk` exposes
  `BaseNode`, `NodeContext`, and a full `NodeManifest`; plugins are discovered via
  Python entry points — third-party plugins require zero core modifications.
- **Decoupled queueing.** The engine depends only on a `JobQueue` port, backed by an
  in-memory queue for development and tests (ARQ-backed queue planned for production).
- **Resilience built in.** Checkpointing, execution replay, and resume-from-failure come
  with the engine, alongside retry policies, timeouts, and cancellation.

## Tech stack

| Layer       | Technology                                                                 |
| ----------- | -------------------------------------------------------------------------- |
| Backend     | Python 3.13 · FastAPI · asyncio · Pydantic v2 · SQLAlchemy 2 · Alembic     |
| Queue       | ARQ (job queue) with a `JobQueue` port abstraction                          |
| Storage     | PostgreSQL · Redis                                                          |
| Auth        | JWT · OAuth2 · Argon2 · RBAC · Fernet-encrypted secrets                    |
| Observability | structlog · OpenTelemetry · Prometheus                                   |
| Frontend    | React · TypeScript · Vite · React Flow · TailwindCSS · Monaco · Zustand     |
| Tooling     | uv · Ruff · mypy (strict) · pytest (95%+ coverage) · GitHub Actions         |

## Repository layout

```
flowforge/
├── backend/        # Python service — domain, application, infrastructure, presentation
├── sdk/            # flowforge-sdk — plugin authoring package (zero core deps)
├── frontend/       # React + TypeScript graph editor and management UI
├── docs/           # architecture, database, SDK, engine, API, deployment, developer
├── examples/       # sample workflows and a reference plugin
├── .github/        # GitHub Actions CI/CD
└── docker-compose.yml
```

## Implementation status

| Phase | Scope                                           | Status |
| ----- | ----------------------------------------------- | ------ |
| 0     | Repository, documentation, license, CI skeleton | ✅ Done |
| 1     | Tooling, lint, typing, testing, Docker          | ✅ Done |
| 2     | Domain: workflow, nodes, graph, policies, RBAC  | ✅ Done |
| 3     | Compiler, engine, expressions, scheduler, SDK   | ⏳ In progress |
| 4     | Persistence, queue, auth, observability         | ⬜ Planned |
| 5     | REST API, WebSockets, webhooks, audit           | ⬜ Planned |
| 6     | Frontend                                        | ⬜ Planned |
| 7     | Docs, examples, optimization, release           | ⬜ Planned |

Tracked live in [ROADMAP.md](ROADMAP.md).

## Quick start

> Prerequisites: Python 3.13+, uv, Node.js 20+.

```bash
# 1. Clone and install backend + SDK
git clone https://github.com/Yasser-Ameur-Dev/flowforge.git
cd flowforge
uv sync --all-packages

# 2. Install and start the frontend (http://localhost:5173)
cd frontend
npm install
npm run dev

# 3. In a second terminal, start the API (http://localhost:8000)
make dev-api
```

The API is served at `http://localhost:8000` with interactive docs at
`http://localhost:8000/docs`. PostgreSQL/Redis and the execution worker are
wired in with the persistence and queueing phases.

## Documentation

- [Architecture](docs/architecture.md)
- [Database schema](docs/database.md)
- [Plugin SDK](docs/sdk.md)
- [Execution engine](docs/engine.md)
- [Workflow format](docs/workflow.md)
- [API reference](docs/api.md)
- [Deployment guide](docs/deployment.md)
- [Developer guide](docs/developer.md)

## Contributing

Please read [CONTRIBUTING.md](CONTRIBUTING.md) before opening an issue or pull
request. All contributors are expected to follow the
[Code of Conduct](CODE_OF_CONDUCT.md).

## Security

Found a vulnerability? See [SECURITY.md](SECURITY.md) for our responsible
disclosure process. Do **not** open a public issue.

## License

Released under the [MIT License](LICENSE).
