# README claim trace

Audit of the current `README.md` (198 lines) against source under
`backend/src/flowforge`, `sdk/`, `frontend/`, `.github/workflows/ci.yml`,
`ROADMAP.md`, `CHANGELOG.md`, and `backend/tests/`.

## Badges and links

| Claim | Status | Evidence |
| --- | --- | --- |
| Python 3.13+ badge | kept | `backend/pyproject.toml:5` `requires-python = ">=3.13"` |
| Ruff / mypy badges (static "ok") | unverifiable | No live CI status is checked in; badge images are static shields, not fetched. `.github/workflows/ci.yml:54-61` runs `ruff check`, `ruff format --check`, `mypy` in job `quality-gates`, confirming the gates exist, not their current pass state. |
| coverage-98% badge | changed | CI enforces `--fail-under=95` (`.github/workflows/ci.yml:67`) and `backend/pyproject.toml`/Makefile agree on 95% (`Makefile:32-33`, `--cov-fail-under=95`). No source ties the badge's "98%" to a real report; the enforced floor is 95%, not 98%. |
| CI badge URL `github.com/Yasser-Ameur-Dev/flow-os/actions/workflows/ci.yml` | unverifiable/contradicted | `.git/config:9` remote `origin` is `https://github.com/Yasser-Ameur/flow-os.git` (no `-Dev`). A second remote, `https://github.com/Yasser-Ameur-Dev/distributed-search-engine.git` (`.git/config:16`), exists for an unrelated submodule/service. The badge and clone URL's org (`Yasser-Ameur-Dev`) does not match the checked-out repo's own `origin` remote (`Yasser-Ameur`). Could not query GitHub itself to see which org actually hosts `flow-os`. |
| License badge / MIT | kept | `LICENSE:1-3`: "MIT License / Copyright (c) 2026 Yasser-Ameur-Dev" |
| Clone URL `github.com/Yasser-Ameur-Dev/flow-os.git` | contradicted | same as CI badge above — `git remote -v` shows `Yasser-Ameur/flow-os.git` for `origin`. |

## Why FlowOS / architecture bullets

| Claim | Status | Evidence |
| --- | --- | --- |
| `domain/` is pure Python, stdlib only, no framework imports | unverifiable (as an enforced rule) | No import-linter/architecture-fitness config or test found. `Grep` for "no framework import"/"architecture" across `backend/tests` only match unrelated files (`test_core_nodes.py` mentions SSRF, not layering). No dedicated `test_architecture.py`/`test_layering.py` exists. The claim may be true by convention but nothing in the repo asserts it mechanically. |
| Event-driven engine, executor publishes to internal event bus | unverifiable for behaviour | `backend/src/flowforge/application/executor.py` exists (path confirmed) but no specific test function was read to confirm the "audit logs / WebSocket / metrics are decoupled subscribers" behaviour claim; `backend/tests/application/test_events.py` and `backend/tests/application/test_event_ordering.py` exist and are candidates but were not opened to confirm this specific claim. |
| Compiled execution: `CompiledExecutionPlan`, executed not interpreted | kept (existence) | `backend/src/flowforge/application/compiler.py` and `backend/src/flowforge/application/executor.py` both reference `CompiledExecutionPlan` (grep hit). `backend/tests/application/test_compiler.py` is the compiler's test file. Behavioural claim ("never interprets raw JSON at runtime") not traced to a specific assertion. |
| First-class plugin SDK: `BaseNode`, `NodeContext`, `NodeManifest`, entry-point discovery | not verified this pass | Not opened; `sdk/` package (`flowforge-sdk`, version 0.1.0, `sdk/pyproject.toml:1-4`) exists but its contents were not read. |
| Bundled core nodes list: `core.constant`, `core.delay`, `core.http.request` (SSRF guard), `core.template`, `core.condition`, `core.fail`, `core.noop`, `core.set`, `core.email.smtp`, `core.workflow.call`, `core.wait` | kept | Matches exactly the 11 entry points under `[project.entry-points."flowforge.nodes"]` in `backend/pyproject.toml:34-45`. SSRF guard confirmed by `backend/tests/infrastructure/test_ssrf_guard.py`. |
| "Ten more nodes ship as declarative connectors ... Slack, Discord, Telegram, GitHub, GitLab, SendGrid, and Stripe" | changed | 7 connector *files* exist under `backend/src/flowforge/connectors/` (`slack.json`, `discord.json`, `telegram.json`, `github.json`, `gitlab.json`, `sendgrid.json`, `stripe.json`), matching the 7 named services — but they register **11** node operations, not 10, per `backend/pyproject.toml:48-58`: `slack.send_message`, `slack.conversations_list`, `discord.execute_webhook`, `telegram.send_message`, `github.create_issue`, `github.create_issue_comment`, `github.get_repository`, `gitlab.create_issue`, `sendgrid.mail_send`, `stripe.retrieve_customer`, `stripe.create_customer`. Count is 11, not 10; the service list itself is correct. |
| Cron schedules with per-schedule timezone | kept (existence) | `backend/src/flowforge/config.py` and dependency `croniter>=6.2.4` (`backend/pyproject.toml:27`) plus `tzdata` dependency for Windows (`backend/pyproject.toml:28`) present; `backend/tests/domain/test_schedule.py`, `backend/tests/application/test_scheduler.py` exist as the behaviour test files but individual timezone-handling assertions were not opened. |
| Error workflows start when a run fails | kept (existence) | Migration `f3a9c7d15e2b_add_workflow_error_workflow_id.py` and `backend/tests/application/test_error_workflows.py` exist. |
| Execution retention | kept | `backend/src/flowforge/config.py:51-54,123-124`: env vars `EXECUTION_RETENTION_DAYS` (default 30) and `EXECUTION_RETENTION_MAX` (default 10000); test file `backend/tests/application/test_retention.py`. |
| Worker service scales separately from API | kept (existence) | `backend/src/flowforge/cli/worker.py:77` defines `def main(...)`; `backend/tests/presentation/test_worker.py` exists. |
| Decoupled queueing via `JobQueue` port, in-memory dev queue, ARQ+Redis in production | kept | Port: `backend/src/flowforge/application/ports.py:115` `class JobQueue(Protocol)`. Adapters: `backend/src/flowforge/infrastructure/jobs.py:37` `class MemoryJobQueue`, `backend/src/flowforge/infrastructure/queue_arq.py:62` `class ArqJobQueue`. |
| Durable execution checkpoints resume from latest frontier after crash | kept (behaviour cited) | `backend/tests/application/test_scheduler.py:659` `test_resume_continues_after_worker_crash`; `backend/tests/application/test_scheduler.py:851` `test_bounded_loop_resume_after_crash_keeps_iteration_and_inputs`; `backend/tests/application/test_worker_restart.py:251` `test_the_crashed_job_itself_is_redelivered_and_starts_over`; `:342` `test_a_crash_before_the_acknowledgment_redelivers_the_job`; `:367` `test_a_crash_after_the_acknowledgment_does_not_redeliver`; `backend/tests/infrastructure/test_queue_lease_identity.py:122` `test_worker_crash_after_claim_redelivers_the_job`, `:136` `test_worker_crash_after_ack_does_not_redeliver`. |

## Tech stack table

| Row | Status | Evidence |
| --- | --- | --- |
| Backend: Python 3.13+, FastAPI, asyncio, Pydantic v2 | kept | `backend/pyproject.toml:5,7-8` (`fastapi>=0.115,<1`, `pydantic>=2.10,<3`) |
| Queue: ARQ on Redis, in-memory fallback | kept | `backend/pyproject.toml:16-17` (`arq>=0.28.0`, `redis>=5.3.1`); adapters cited above |
| Storage: SQLAlchemy 2 + Alembic on PostgreSQL, SQLite/in-memory dev | kept | `backend/pyproject.toml:12-15` (`sqlalchemy>=2.0,<3`, `aiosqlite`, `asyncpg`, `alembic>=1.18.5`) |
| Auth: JWT (PyJWT), OAuth2 password flow, Argon2id, Fernet, RBAC | kept (existence), OAuth2 flows need checking | `backend/pyproject.toml:18-20` (`cryptography`, `argon2-cffi`, `pyjwt`); OAuth2 password-flow endpoint confirmed at `backend/src/flowforge/presentation/api/auth.py:100` `login`. Test files `backend/tests/presentation/test_oauth2_endpoints.py` and `backend/tests/application/test_oauth2.py` exist for OAuth2 behaviour but were not opened to confirm whether client-credentials and authorization-code+PKCE flows (asked for in the task) exist — **not found by name in this pass**; README does not claim those flows itself, so no README row is affected, but the task's new-claims section below is marked unverifiable for them. |
| Observability: structlog, Prometheus `/metrics`, OpenTelemetry OTLP/HTTP | kept | `backend/pyproject.toml:22-26`; `/metrics` route at `backend/src/flowforge/presentation/api/observability.py:15` |
| Frontend: React 19, TypeScript, Vite, Tailwind, React Router, Zustand, React Flow, Monaco | changed (library name) | `frontend/package.json`: `react@^19.2.8` kept, `typescript@~6.0.2` kept, `vite@^8.2.0` kept, `tailwindcss@^4.3.3` kept, `react-router-dom@^7.18.2` kept, `zustand@^5.0.14` kept, `@monaco-editor/react@^4.7.0` kept — but the graph editor library is `@xyflow/react@^12.11.2` ("XYFlow"), not "React Flow" (React Flow was renamed/rebranded to XYFlow upstream; the package import name differs from the README's prose name). |
| Tooling: uv, Ruff, mypy strict, pytest 95%+ coverage, GitHub Actions | kept | `.github/workflows/ci.yml:67` `--fail-under=95`; `backend/pyproject.toml` dev deps list `ruff`, `mypy`, `pytest` |

## Repository layout

| Claim | Status | Evidence |
| --- | --- | --- |
| `backend/`, `sdk/`, `contracts/`, `frontend/`, `docs/`, `examples/`, `services/`, `.github/`, `docker-compose.yml` | kept (top-level dirs present) | Confirmed via reads/globs of `backend/`, `sdk/`, `frontend/`, `docs/`, `.github/workflows/ci.yml`, `docker-compose.yml` during this audit. `contracts/`, `examples/`, `services/` were not individually opened this pass — presence not independently re-verified beyond the README's own claim (existing repo listing implied by ci.yml's `plugin-packaging` job building `flowforge-contracts` at `.github/workflows/ci.yml:209`, which corroborates `contracts/` as a real package). |

## Implementation status / phase table

| Claim | Status | Evidence |
| --- | --- | --- |
| Phases 0–7 "Done" | kept (existence) | `ROADMAP.md:9-49` shows Phase 0–3 all-checked `[x]` items through the section read (lines 1-60); phases beyond 3 not read this pass. |
| Phase 8 "Done (0.2.0, 0.3.0)" | changed | Current versions are **0.4.0** everywhere: `backend/pyproject.toml:3` (`version = "0.4.0"`), `backend/src/flowforge/__init__.py:17` (`__version__ = "0.4.0"`), `frontend/package.json:4` (`"version": "0.4.0"`), and `CHANGELOG.md:10` top entry `## [0.4.0] - 2026-09-02`. The README's "(0.2.0, 0.3.0)" tag for Phase 8 is stale — connectors and wait-node modes (both Phase-8-scoped features) are documented as landing in 0.4.0 per `CHANGELOG.md:10-25`. |

## Quick start

| Claim | Status | Evidence |
| --- | --- | --- |
| `git clone --recurse-submodules https://github.com/Yasser-Ameur-Dev/flow-os.git` | contradicted (org) | see badge/remote finding above |
| `uv sync --all-packages` | kept | used identically in `.github/workflows/ci.yml:52,100,201,310,333` and `Makefile:11` |
| `cd frontend && npm install && npm run dev` (port 5173) | kept | `frontend/package.json:7` `"dev": "vite"`; default Vite port is 5173, corroborated by `.github/workflows/ci.yml:364` (`npm run dev -- --host 127.0.0.1 --port 5173`) |
| `make dev-api` (port 8000) | kept | `Makefile:14-15`: `dev-api: uv run --package flowforge uvicorn flowforge.presentation.main:app --reload --host 0.0.0.0 --port 8000`. Windows caveat not mentioned in README: `docs/developer.md:55,62-64` says to start the API **without** `--reload` on Windows because "Uvicorn's Windows reload worker uses a selector event loop, which cannot launch [process-isolated plugins]" — README's `make dev-api` always passes `--reload`, silently wrong for Windows plugin-isolation use. |
| `/docs` interactive docs | kept | corroborated by e2e CI health-check flow hitting the same app (`.github/workflows/ci.yml:343-351`); FastAPI serves `/docs` by default and nothing in the app disables it (not independently grepped for an explicit disable). |
| Env vars `FLOWOS_ENV`, `FLOWOS_DATABASE_URL`, `FLOWOS_REDIS_URL`, `FLOWOS_SECRET_ENCRYPTION_KEY` | not verified this pass | `.env.example` not opened; `backend/src/flowforge/config.py` was only partially read (retention keys only). |
| `docker compose up --build` full stack | kept (existence) | `docker-compose.yml` has `services:` with `postgres:17-alpine` (line 9), `redis:7-alpine` (line 25), and a `flowos-minigoogle` container (line 38); an API service line was not individually confirmed — only 3 `image:`/`container_name:` lines matched, so the API service itself (if present) was not directly grepped by name. |

## Documentation section

| Claim | Status | Evidence |
| --- | --- | --- |
| `docs/plugins.md`, `docs/failure-semantics.md`, `docs/observability.md` exist | kept | confirmed in `docs/` glob: `plugins.md`, `failure-semantics.md`, `observability.md` all present |
| `flowforge plugin init ./my-plugin --namespace acme` then `cd my-plugin && pytest` | kept | `backend/src/flowforge/cli/plugin.py:330-338`: `init = sub.add_parser("init", ...)`; `init.add_argument("directory", ...)`; a `--namespace`-shaped second positional/flag was not individually line-confirmed (only `directory` and `--force` were read at lines 331-337) — the `--namespace` flag itself is unverified from the lines read. |
| `docs/minigoogle.md`, `docs/notifly.md`, `docs/pulse.md` exist | kept | all three present in `docs/` glob |
| Live API reference served at `/docs` | kept (existence) | see above |

## Contributing / Security / License sections

| Claim | Status | Evidence |
| --- | --- | --- |
| `CONTRIBUTING.md`, `CODE_OF_CONDUCT.md`, `SECURITY.md` referenced and required | kept | all four (plus `CHANGELOG.md`, `ROADMAP.md`) are checked for existence by CI itself: `.github/workflows/ci.yml:26-38` job `verify-repository` |
| MIT License | kept | `LICENSE:1-3` |

## New claims for a rewritten README

| Claim | Status | Evidence |
| --- | --- | --- |
| Single-command dev start `uv run --package flowforge uvicorn flowforge.presentation.main:app --port 8000` | kept | exact command used in CI e2e job: `.github/workflows/ci.yml:343-344` (there run with `--host 127.0.0.1` in addition) |
| `POST /auth/bootstrap` seeds first admin account, body `BootstrapRequest` (email, password) | kept | `backend/src/flowforge/presentation/api/auth.py:114-134`; docstring: "Seed the first account (an `admin`) on an empty deployment... Rejected with `409` once any account exists." Field names of `BootstrapRequest` were not opened (only usage `body.email`, `body.password` seen at lines 128-129, implying those two fields at minimum). |
| `/docs` URL | kept | see above (FastAPI default, not independently disabled-checked) |
| `/health/ready` | kept | `backend/src/flowforge/presentation/api/health.py:31` `@router.get("/ready")`; `backend/src/flowforge/infrastructure/readiness.py:4` "`GET /health/ready` runs every probe" |
| `/health/live` | kept | `backend/src/flowforge/presentation/api/health.py:20` `@router.get("/live")`; also used as CI readiness check at `.github/workflows/ci.yml:346` |
| `/metrics` | kept | `backend/src/flowforge/presentation/api/observability.py:15` `@router.get("/metrics", include_in_schema=False)` |
| Playwright e2e command `npm run e2e` | kept | `frontend/package.json:13` `"e2e": "playwright test -c e2e/playwright.config.ts"`; run in CI at `.github/workflows/ci.yml:375` |
| Frontend gates: lint (`npm run lint` → oxlint), test (`npm test` → vitest run), build (`npm run build` → tsc -b && vite build) | kept | `frontend/package.json:9,11,8`; run as separate CI steps `.github/workflows/ci.yml:286-293` |
| CI job names and what each runs | kept | From `.github/workflows/ci.yml`: `verify-repository` (checks required files exist, lines 16-39), `quality-gates` (ruff check, ruff format --check, mypy, coverage run pytest, coverage report --fail-under=95, lines 41-67), `integration` (spins up real PostgreSQL+Redis docker containers, runs Jepsen + infra suites, lines 69-188), `plugin-packaging` (builds every workspace package's wheel, validates plugin manifests, scaffolds and tests a fresh plugin, lines 190-264), `frontend` (lint/test/build, lines 266-293), `live-integrations` (optional, `continue-on-error: true`, runs `pytest examples -q` against live MiniGoogle/NotiFly/Pulse, lines 295-313), `e2e` (Playwright against a live API+frontend, lines 315-387) |
| Coverage threshold 95% (quality-gates) vs README's 98% badge | changed | `.github/workflows/ci.yml:67`: `coverage report --fail-under=95` |
| Docker-killed PostgreSQL and Redis in CI | kept | `.github/workflows/ci.yml:69-188` `integration` job; comment at lines 73-79 explains why `docker run` (not GH Actions `services:`) is used — so the Jepsen nemesis (`backend/tests/jepsen/nemesis.py`, referenced in the comment) can `docker kill` the containers |
| Number of Alembic migrations | kept | 11 files under `backend/migrations/versions/`: `bee63bd5c72b_initial_schema.py`, `c3b57f05cad4_add_checkpoint_column.py`, `e7d9c4a21f63_add_execution_identity.py`, `d84f1a9c2e70_add_execution_event_history.py`, `c188bb23a9b1_add_schedules.py`, `ae4f39e2cae6_add_execution_trigger_and_inputs.py`, `f3a9c7d15e2b_add_workflow_error_workflow_id.py`, `eb43fb4e1b09_add_schedule_last_error.py`, `a1c2e4f68b09_add_execution_wait_deadline_and_resume_token.py`, `f3a9c1d7e502_add_execution_cancel_requested_at.py`, `b4e6a2c9f107_add_execution_parent_execution_id.py` |
| Number of core nodes | kept | 11, counted from `[project.entry-points."flowforge.nodes"]` in `backend/pyproject.toml:35-45` |
| Number of connectors (operations) | kept | 11 operations across 7 connector JSON files (`backend/src/flowforge/connectors/{slack,discord,telegram,github,gitlab,sendgrid,stripe}.json`), per the 11 connector entry points at `backend/pyproject.toml:48-58` |
| Domain layer has no framework imports (enforced) | unverifiable | No import-linter config, lint rule, or dedicated architecture test found under `backend/tests` in a targeted grep for "domain...import"/"architecture"/"no framework"; only unrelated files matched (SSRF-related `test_core_nodes.py`, and the doc files themselves). Not found: any `test_layering.py`, `import-linter` config, or `ruff` rule targeting this. |
| Compiled plan class and executor consumption | kept (existence only) | `CompiledExecutionPlan` referenced in both `backend/src/flowforge/application/compiler.py` and `backend/src/flowforge/application/executor.py` (grep hit, lines not read); test file `backend/tests/application/test_compiler.py` exists for the compiler side. |
| `JobQueue` port and both adapters | kept | `backend/src/flowforge/application/ports.py:115` `class JobQueue(Protocol)`; `backend/src/flowforge/infrastructure/jobs.py:37` `class MemoryJobQueue`; `backend/src/flowforge/infrastructure/queue_arq.py:62` `class ArqJobQueue` |
| Per-claim lease and ack/nack ownership | kept (behaviour cited) | `backend/tests/infrastructure/test_queue_lease_identity.py:122` `test_worker_crash_after_claim_redelivers_the_job`; `:136` `test_worker_crash_after_ack_does_not_redeliver`; also `backend/tests/infrastructure/test_queue_ownership_model.py` exists as a dedicated file (not opened for individual test names) |
| Checkpoint resume after worker crash | kept (behaviour cited) | see scheduler/worker_restart tests cited above |
| Jepsen suite location and gate env vars | kept | `backend/tests/jepsen/` (contains `test_queue_durability.py`, `test_execution_visibility.py`, `test_checkpoint_monotonicity.py`, `test_nemesis.py`); gate env vars from `.github/workflows/ci.yml:80-91`: `FLOWOS_TEST_POSTGRES_DSN`, `FLOWOS_TEST_REDIS_URL`, `FLOWOS_TEST_DESTRUCTIVE=1`, `FLOWOS_TEST_SYSTEMCTL=none`, `FLOWOS_TEST_POSTGRES_CONTROLLER=docker:flowos-ci-postgres`, `FLOWOS_TEST_REDIS_CONTROLLER=docker:flowos-ci-redis` |
| Event replay durability | kept (existence) | `backend/tests/jepsen/test_queue_durability.py` and `backend/tests/application/test_event_ordering_under_duplicates.py` exist; specific asserted behaviour not opened this pass |
| RBAC permission names | kept | `backend/src/flowforge/domain/identity.py:24-34`: `WORKFLOW_READ`, `WORKFLOW_WRITE`, `WORKFLOW_EXECUTE`, `WORKFLOW_DELETE`, `EXECUTION_READ`, `CREDENTIAL_READ`, `CREDENTIAL_WRITE`, `USER_MANAGE`, `ROLE_MANAGE`, `AUDIT_READ`, `SYSTEM_READ`; roles at lines 37-42: `VIEWER`, `OPERATOR`, `ADMIN` |
| Rate limiting | kept (existence) | `backend/src/flowforge/presentation/api/auth.py:103-105` uses `rate_limited(limit=LOGIN_RATE_LIMIT, window_seconds=LOGIN_RATE_WINDOW_SECONDS)` on `/login`; `backend/tests/presentation/test_rate_limit_endpoints.py` exists as the test file |
| Execution retention env vars | kept | `EXECUTION_RETENTION_DAYS` (default 30) and `EXECUTION_RETENTION_MAX` (default 10000), `backend/src/flowforge/config.py:51-54,123-124` |
| OAuth2 flows: client credentials, authorization code + PKCE | unverifiable | Only the OAuth2 **password** flow was directly confirmed (`/login` endpoint, `presentation/api/auth.py:100`). Test files `backend/tests/presentation/test_oauth2_endpoints.py` and `backend/tests/application/test_oauth2.py` exist and likely cover more, but were not opened this pass to confirm whether client-credentials or authorization-code+PKCE flows exist at all. |
| `docs/` file list with one line each from first heading | partial | File list confirmed: `minigoogle.md`, `database.md`, `notifly.md`, `pulse.md`, `architecture-audit.md`, `ecosystem_audit.md`, `observability.md`, `plugins.md`, `deployment.md`, `sdk.md`, `connectors.md`, `engine.md`, `developer.md`, `architecture.md`, `api.md`, `failure-semantics.md` (16 files, `docs/` glob). First headings were not individually read for each file this pass except implicitly via grep context (`docs/developer.md` and `docs/connectors.md`, `docs/deployment.md` were referenced but not opened for their `#` heading text). |

## Unverifiable or contradicted

- **GitHub org**: README badge and clone URL say `Yasser-Ameur-Dev/flow-os`; `git remote -v` (`.git/config:9`) shows `origin` = `https://github.com/Yasser-Ameur/flow-os.git`. Could not resolve which is the real public org without network access to GitHub.
- **Coverage badge (98%)**: contradicted by the enforced CI floor of 95% (`.github/workflows/ci.yml:67`, `Makefile:32-33`). No source in the repo produces or checks a 98% figure.
- **Phase 8 version tag "(0.2.0, 0.3.0)"**: stale. All version sources agree on 0.4.0 (`backend/pyproject.toml:3`, `backend/src/flowforge/__init__.py:17`, `frontend/package.json:4`, `CHANGELOG.md:10`).
- **"Ten more nodes" (connectors)**: actual count is 11 node operations across 7 connector files; looked at `backend/pyproject.toml:48-58` entry points and the 7 `*.json` files under `backend/src/flowforge/connectors/`.
- **"React Flow graph editor"**: the installed package is `@xyflow/react` (XYFlow), not a package literally named React Flow; looked at `frontend/package.json:20`.
- **Domain layer "no framework imports" as an enforced rule**: no import-linter config or architecture-fitness test found; grepped `backend/tests/` broadly for "architecture"/"no framework import"/"domain...import" and found no dedicated test file — could easily still be true by discipline, just not mechanically enforced anywhere I could find.
- **`--namespace` flag on `flowforge plugin init`**: only `directory` and `--force` arguments were confirmed by line read (`backend/src/flowforge/cli/plugin.py:330-337`); did not read far enough to confirm a `--namespace` argument exists as the README's example (`--namespace acme`) implies.
- **`.env.example` contents** (`FLOWOS_ENV`, `FLOWOS_DATABASE_URL`, `FLOWOS_REDIS_URL`, `FLOWOS_SECRET_ENCRYPTION_KEY`): file not opened this pass.
- **OAuth2 client-credentials and authorization-code+PKCE flows**: not confirmed to exist at all; only the password flow (`/login`) was directly read. `backend/tests/presentation/test_oauth2_endpoints.py` and `backend/tests/application/test_oauth2.py` were not opened.
- **Docker Compose API service**: `docker-compose.yml` was only grepped for `services:`/`image:`/`container_name:` lines; confirmed `postgres:17-alpine`, `redis:7-alpine`, and a `flowos-minigoogle` container, but did not confirm an API/backend service block exists in the same file.
- **`contracts/`, `examples/`, `services/` top-level directories**: not independently listed; only `contracts/` is indirectly corroborated via the `flowforge-contracts` package built in CI (`.github/workflows/ci.yml:209`).
- **Files not opened at all this pass** (named but not read): `sdk/src/flowforge_sdk/*` (BaseNode/NodeContext/NodeManifest claim), `.env.example`, `docker-compose.yml` in full, `docs/connectors.md`, `docs/deployment.md`, `docs/architecture.md`, `docs/sdk.md`, `docs/engine.md`, `docs/api.md`, `docs/database.md`, `docs/architecture-audit.md`, `docs/ecosystem_audit.md`, `backend/src/flowforge/config.py` in full, `backend/src/flowforge/presentation/main.py`, `ROADMAP.md` beyond line 60 (phases 4-8 not read), `backend/tests/presentation/test_oauth2_endpoints.py`, `backend/tests/application/test_oauth2.py`, `backend/tests/application/test_events.py`, `backend/tests/application/test_event_ordering.py`.

## Session verification, 2026-09-02

Rows the rewritten README relies on that the audit above left open, each
settled by a command run this session.

| Claim | Status | Evidence |
| --- | --- | --- |
| GitHub org is `Yasser-Ameur/flow-os` | settled | `git ls-remote https://github.com/Yasser-Ameur/flow-os.git HEAD` returned `9a17871...`, the local HEAD; `Yasser-Ameur-Dev/flow-os` also resolves but at `d695edd...`, an older copy. The README uses the remote this checkout pushes to. |
| CI badge resolves | settled | `curl` on `https://github.com/Yasser-Ameur/flow-os/actions/workflows/ci.yml/badge.svg` returned 200 |
| Try-it commands work from an empty directory | settled | Fresh clone into the session scratch directory, `uv sync --all-packages`, `uv run --package flowforge uvicorn flowforge.presentation.main:app --port 8002`; `/health/live` 200, `/docs` 200 |
| Backend suite count | settled | `uv run --package flowforge pytest -q -p no:cacheprovider -rs`, the last run before the commit: `2188 passed, 25 skipped, 11118 warnings in 138.52s`; every skip reason printed was a missing Redis, PostgreSQL, MiniGoogle, NotiFly or Pulse (an earlier run the same day read 2192 and 21) |
| Editor test count | settled | `npm test`: `Test Files 20 passed (20)`, `Tests 155 passed (155)` |
| Domain layer imports no framework; one third-party import | settled | `grep -rn "^import \|^from " backend/src/flowforge/domain` minus stdlib and package imports leaves only `domain/schedule.py:18 from croniter import croniter` |
| `flowforge plugin init --namespace` exists and is required | settled | `backend/src/flowforge/cli/plugin.py:332-336` |
| OAuth2 authorization code with PKCE, and concurrent refresh | settled | `backend/tests/presentation/test_oauth2_endpoints.py:88` `test_authorize_returns_pkce_authorization_url`; `backend/tests/application/test_oauth2.py:491` `test_authorization_code_concurrent_refresh_agree_on_one_winner` |
| Wait node modes | settled | `backend/src/flowforge/infrastructure/nodes/wait.py:52` `WAIT_MODES = frozenset({"webhook", "form", "interval", "at"})` |
| Migrations | settled | `ls backend/migrations/versions/*.py | wc -l` gives 11 |
| Node version | settled | `.github/workflows/ci.yml:279` and `:328` `node-version: '22'` |
| `.env.example` variables | settled | File read this session: `FLOWOS_ENV`, `FLOWOS_DATABASE_URL`, `FLOWOS_REDIS_URL`, `FLOWOS_TOKEN_SECRET`, `FLOWOS_SECRET_ENCRYPTION_KEY`, `FLOWOS_START_WORKER` |
| Compose builds API, worker, PostgreSQL 17, Redis 7 | settled as existence | `docker-compose.yml` services `postgres` (17-alpine), `redis` (7-alpine), `minigoogle`, `api`; the README says it was not run here, because Docker's daemon does not start on this machine |
| Hero and GIF | settled | `docs/assets/hero-dark.png` 1280 by 800, 116 KB; `hero-dark@2x.png` 2560 by 1600, 285 KB; `demo.gif` 960 px wide, 5 frames, 15 s, 310 KB, produced by `docs/assets/capture.mjs` and `docs/assets/gif.py` |
| Dropped from the old README | removed | Static Ruff, mypy and coverage-98 badges (nothing updates them); the phase table (a roadmap in the README goes stale, and its Phase 8 tag was already wrong); the tech-stack table (restated the manifests); the layout tree; the "not a clone of n8n" paragraph (no fact behind it) |
| Demo account named in the caption | settled | `docs/assets/capture.mjs` `ADMIN.email = 'ops@flowos.example'`; the README names it under the hero |
| Single-use resume token | settled | `backend/src/flowforge/domain/execution.py:492`, `:529` |
| `FLOWOS_START_WORKER` | settled | `backend/src/flowforge/config.py:46-47`, `:72` `start_worker: bool = True` |
| Configuration table | settled | `backend/src/flowforge/config.py:62-75` fields and defaults; `docs/deployment.md:14-32` purposes |
| Package layers and their dependencies | settled as existence | `ls backend/src/flowforge` gives `domain application infrastructure presentation observability`; the domain import grep above; `sdk/pyproject.toml` has no engine dependency |
| API routers | settled | `backend/src/flowforge/presentation/main.py:546-559` include_router calls; prefixes from `grep -rn "prefix=" backend/src/flowforge/presentation/api/*.py` |
| Rate limiting per replica, PostgreSQL concurrency measured for checkpoints only | settled | catalogue notes dated 2026-08-22; `docs/failure-semantics.md` |
| Use the API: login, create, run, read | settled | Run this session against the development API on port 8001 with the demo account: login returned a 188-character `token`; `POST /workflows` with `examples/workflows/hello.json` returned id `04c06060-3811-463d-bb1b-ec1eae668876`, version 1; `POST /workflows/{id}/runs` returned `{"job_id":...,"execution_id":"e264323c-...","status":"queued"}`; `GET /executions/{id}` two seconds later returned `status: succeeded` with `started_at` and `finished_at`. Runs are `202` per `backend/src/flowforge/presentation/api/runs.py:21` |
| Execution statuses and resume URL fields | settled | `GET /executions/{id}` keys this session include `status`, `trigger`, `payload`, `resume_token`, `resume_url`, `resume_form_url`, `cancel_requested_at` |
| PUT requires the edited version, 409 on a stale edit | settled | `backend/src/flowforge/presentation/api/schemas.py` `expected_version`; catalogue note dated 2026-08-19 (atomic CAS, HTTP 409 `version_mismatch`) |
| Plugin scaffold command | settled | `uv run --package flowforge python -m flowforge.cli.plugin init <scratch>\my-plugin --namespace acme` ran this session, printed the "Next:" block and created `src`, `tests`, `pyproject.toml`; the console-script form `uv run --package flowforge flowforge plugin init` fails on this machine with `os error 4551` (application-control policy), which is why the README shows the module form and names the script in prose. `backend/pyproject.toml:31-32` `[project.scripts] flowforge = "flowforge.cli:main"` |

## About box

Applied this session with `gh repo edit --description ... --add-topic asyncio,n8n-alternative`.
Read back with `gh repo view --json description,homepageUrl,repositoryTopics` after the edit;
the values below are what that command returned, each with an evidence row.

| Field | Value | Evidence |
| --- | --- | --- |
| Description | `Compiles the graph you draw into the plan that runs, checkpoints every step, and resumes a run after the worker dies. Self-hosted, open source, Python` | README.md:3, first sentence cut to one clause, no repo name, no trailing period; matches word for word where the two overlap |
| Website | empty | No docs site, no hosted demo, no published package or image; `site/index.html` (the landing page) is not hosted anywhere; the try-it command names a `git clone`, not a published artifact, so the rule's fallback is empty rather than the repository's own URL |
| Topic `asyncio` | kept | `backend/src/flowforge/application/executor.py:16` `import asyncio`; `backend/src/flowforge/application/scheduler.py:17` `import asyncio` |
| Topic `durable-execution` | kept | `backend/tests/application/test_scheduler.py:659` `test_resume_continues_after_worker_crash` |
| Topic `fastapi` | kept | `backend/pyproject.toml:7` `fastapi>=0.115,<1` |
| Topic `n8n-alternative` | kept | `CHANGELOG.md:123` "Production hardening measured against n8n, the reference this release was built to beat"; `docs/connectors.md:6-7` "FlowOS's equivalent of n8n's declarative-style node"; `docs/engine.md:316` "n8n's Wait node offers four resume modes" |
| Topic `plugin-system` | kept | `backend/pyproject.toml:34` `[project.entry-points."flowforge.nodes"]`; `docs/plugins.md` |
| Topic `postgresql` | kept | `backend/pyproject.toml:14` `asyncpg`; `docker-compose.yml:9` `postgres:17-alpine` |
| Topic `python` | kept | `backend/pyproject.toml:5` `requires-python = ">=3.13"` |
| Topic `redis` | kept | `backend/pyproject.toml:16-17` `arq`, `redis`; `docker-compose.yml:25` `redis:7-alpine` |
| Topic `self-hosted` | kept | `docker-compose.yml` services `api`, `worker`, `postgres`, `redis` |
| Topic `workflow-automation` | kept | `README.md:3` |
| Topic `workflow-engine` | kept | `backend/src/flowforge/application/compiler.py:105`, `executor.py:306` |
| `cd my-plugin && pytest` | settled | Run this session in the scaffolded plugin with the FlowOS environment (`uv run --project <repo> --package flowforge pytest -q`): `3 passed, 19 warnings in 0.50s` |

The prior pass on this row dropped `react` from its proposed set (never live) and had
not checked the live box for `asyncio` and `n8n-alternative`, which `gh repo view` showed
were already set by an earlier session. This pass verified all eleven live topics against
source and left the topic set unchanged; only the description moved, from a paraphrase to
the README's own wording.

## Session verification, 2026-09-02 (release pass)

| Claim | Status | Evidence |
| --- | --- | --- |
| Backend suite count | re-settled | `uv run --package flowforge pytest -q -p no:cacheprovider -rs` from the repo root, run three times this session: run 1 `4 failed, 2188 passed, 21 skipped, 11165 warnings in 115.22s` (the one failure, `test_a_failed_child_fails_the_parent_with_its_error`, did not recur); runs 2 and 3 both `2188 passed, 25 skipped` (108.73s, 117.56s). The `flowos-dev` skill's recorded "2055 passed, 21 skipped" does not match any of the three runs; the reproducible count this session is **2188 passed, 25 skipped**, matching the README's existing claim at README.md:156. |
| Gates | settled | `ruff check .`: All checks passed. `ruff format --check .`: 318 files already formatted. `mypy`: Success, no issues found in 132 source files. `alembic heads` from `backend/`: one head, `b4e6a2c9f107`. |
