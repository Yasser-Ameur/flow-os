# FlowForge Roadmap

This roadmap tracks implementation progress against the phases defined in the
project plan. Completed phases and milestones are marked, upcoming work is
prioritized, and the document stays synchronized with the codebase.

Legend: ✅ done · ⏳ in progress · ⬜ planned

## Phase 0 — Repository

> Foundation: repository, documentation, license, CI skeleton.

- [x] Initialize `flowforge` monorepo and public GitHub repository
- [x] MIT license
- [x] README with project overview and status table
- [x] CONTRIBUTING, CODE_OF_CONDUCT, SECURITY, CHANGELOG
- [x] ROADMAP (this file)
- [x] `.gitignore`
- [ ] CI skeleton (GitHub Actions lint/type/test placeholders)
- [ ] Push initial history to GitHub

**Status:** ⏳ In progress

## Phase 1 — Tooling

> Build and quality tooling: lint, typing, testing, Docker, health endpoint.

- [ ] uv workspace with `backend` and `sdk` members
- [ ] Ruff (format + lint) configuration
- [ ] mypy strict configuration
- [ ] pytest, pytest-asyncio, factory_boy, fakeredis configuration
- [ ] Frontend scaffold (Vite + React + TypeScript + Tailwind)
- [ ] Makefile with common targets
- [ ] docker-compose (PostgreSQL, Redis, API, worker, frontend)
- [ ] Health endpoints (liveness/readiness) with tests

**Status:** ⬜ Planned

## Phase 2 — Domain

> Pure Python domain layer (stdlib only).

- [ ] Workflow aggregate with nodes and edges
- [ ] Graph validation and cycle detection
- [ ] Retry and timeout policies
- [ ] Execution state value objects
- [ ] User, role, and RBAC models

**Status:** ⬜ Planned

## Phase 3 — Compiler and engine

> The execution engine: compile once, execute a validated plan.

- [ ] Topological ordering and parallel batch planner
- [ ] Workflow compiler to `CompiledExecutionPlan`
- [ ] Async DAG executor
- [ ] Conditional branches and loops
- [ ] Retry, timeouts, cancellation
- [ ] Event bus with core execution events
- [ ] Checkpointing, replay, resume
- [ ] Expression and variables engine
- [ ] `flowforge-sdk` (`BaseNode`, `NodeContext`, `NodeResult`, manifest)
- [ ] Entry-point node registry
- [ ] Scheduler (manual, cron, webhook) via `JobQueue` port
- [ ] Core node types

**Status:** ⬜ Planned

## Phase 4 — Persistence and infrastructure

- [ ] SQLAlchemy 2 models
- [ ] Alembic migrations
- [ ] Repository adapters
- [ ] `ARQJobQueue` and `MemoryJobQueue`
- [ ] Fernet-encrypted secret storage
- [ ] JWT and OAuth2 authentication
- [ ] RBAC enforcement
- [ ] structlog, Prometheus, OpenTelemetry

**Status:** ⬜ Planned

## Phase 5 — API

- [ ] Auth endpoints
- [ ] Workflow CRUD
- [ ] Executions and history
- [ ] Credentials
- [ ] Node registry endpoints
- [ ] Webhook trigger endpoints
- [ ] WebSocket execution streaming
- [ ] Audit logs
- [ ] Rate limiting

**Status:** ⬜ Planned

## Phase 6 — Frontend

- [ ] Authentication flow and token store
- [ ] API client and Zustand stores
- [ ] Workflow list page
- [ ] React Flow graph editor
- [ ] Monaco editor node configuration
- [ ] Live execution viewer (WebSocket)
- [ ] Credentials manager
- [ ] Settings and RBAC-aware UI

**Status:** ⬜ Planned

## Phase 7 — Documentation, examples, release

- [ ] Architecture diagrams and guide
- [ ] Database schema reference
- [ ] Execution engine guide
- [ ] Plugin SDK guide
- [ ] API reference
- [ ] Deployment guide
- [ ] Developer guide
- [ ] Sample workflows and reference plugin
- [ ] Finalize README
- [ ] Cut `v0.1.0`

**Status:** ⬜ Planned

## Milestones

| Milestone | Target     | Phases     |
| --------- | ---------- | ---------- |
| v0.1.0    | TBD        | 0–7        |

## Contributing to the roadmap

Open an issue or pull request to propose changes. Roadmap updates land in the
same commit as the feature they describe so the document never drifts.
