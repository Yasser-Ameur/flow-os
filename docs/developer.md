# Developer Guide

Onboarding, local setup, quality gates, and contribution conventions for the
FlowOS monorepo.

## Repository layout

```
flowos/
├── backend/        # Python service
│   ├── src/flowforge/
│   │   ├── domain/          # pure Python (stdlib only)
│   │   ├── application/     # compiler, executor, scheduler, events, services
│   │   ├── infrastructure/  # repositories, queues, plugins, security
│   │   ├── observability/   # logging, metrics, tracing
│   │   └── presentation/    # FastAPI composition root + routers
│   ├── migrations/          # Alembic migrations
│   └── tests/
├── sdk/            # flowforge-sdk — node authoring primitives (zero deps)
│   ├── src/flowforge_sdk/
│   └── tests/
├── contracts/      # flowforge-contracts — plugin protocol wire contracts
├── frontend/       # React + TypeScript management UI
├── docs/           # this documentation set
├── examples/       # sample workflows and a reference plugin
└── docker-compose.yml
```

## Prerequisites

- Python 3.13+ (CI runs 3.14)
- [uv](https://docs.astral.sh/uv)
- Node.js 20+ (frontend)

## First-time setup

```bash
# Python workspace (backend + sdk + contracts)
uv sync --all-packages

# Frontend
cd frontend && npm install && cd ..
```

## Running the API

```bash
# Backend (dev mode, in-memory adapters, hot reload)
make dev-api          # or: uv run --package flowforge uvicorn flowforge.presentation.main:app --reload --port 8000

# Frontend (separate terminal)
make dev-frontend     # or: cd frontend && npm run dev
```

On Windows, start the API without ``--reload`` when process-isolated plugins
are enabled:

```powershell
uv run --package flowforge python -m uvicorn flowforge.presentation.main:app --port 8000
```

Uvicorn's Windows reload worker uses a selector event loop, which cannot launch
the subprocess transport required by process-isolated plugins. The API will
isolate that plugin failure, but running without reload keeps all plugins
available.

Seed the first (admin) account, then run a workflow through the UI or API. The
API docs are at `http://localhost:8000/docs`.

## Quality gates

Every change must pass all gates. `make check` runs the Python gates; the
frontend gates run separately.

| Gate          | Command                                                  |
| ------------- | -------------------------------------------------------- |
| Format        | `uv run --package flowforge ruff format --check .`        |
| Lint          | `uv run --package flowforge ruff check .`                 |
| Types         | `uv run --package flowforge mypy --strict`                |
| Tests (coverage) | `uv run --package flowforge pytest --cov --cov-fail-under=95 -q` |
| SDK tests     | `uv run --package flowforge-sdk pytest -q` (from `sdk/`)  |
| Frontend lint | `npm run lint` (from `frontend/`)                         |
| Frontend build| `npm run build` (from `frontend/`)                        |
| Plugin packaging | `uv build --package flowos-demo-nodes`                |
| Frontend lint | `cd frontend && npm run lint`                             |
| Frontend build| `cd frontend && npm run build` (tsc + vite)               |

CI runs the Python gates on every push and pull request
(`.github/workflows/ci.yml`). The frontend gates are not yet wired into CI —
run them locally when you touch the frontend.

Conventions enforced by the gates:

- Ruff: line length 100, double-quoted strings, isort with first-party
  imports (`flowforge`, `flowforge_sdk`, `flowforge_contracts`).
- mypy: **strict** mode over `backend/src`, `sdk/src`, `contracts/src`.
- Coverage: **≥ 95%** across `backend/src/flowforge` and
  `contracts/src/flowforge_contracts`.
- pytest: `asyncio_mode = auto`, markers declared in `pyproject.toml`
  (`integration` requires Docker-backed PostgreSQL and Redis).

## Common development tasks

### Add a core node

> Adding an **integration** (an external service) means writing a *plugin*,
> not a built-in node: see `docs/plugins.md` and copy
> `examples/reference_plugin`. The steps below are for nodes bundled with the
> engine itself.

1. Create `backend/src/flowforge/infrastructure/nodes/<name>.py` as a
   `flowforge_sdk.BaseNode` subclass (see the [SDK guide](sdk.md) and the
   existing nodes for the pattern).
2. Register it in `backend/src/flowforge/infrastructure/nodes/__init__.py`
   through the `flowforge.nodes` entry-point group (re-export the class so the
   plugin is importable).
3. Test it in `backend/tests/infrastructure/nodes/` following the existing
   node tests (returned failure on bad config, output shape, retry/timeout
   interaction where relevant).

### Change the workflow format or graph rules

The workflow aggregate lives in `domain/workflow.py` and validation is
collected by `Workflow.create` → `validate()`. Add a `ValidationIssue` for new
rules (codes/severities in `domain/errors.py`) and extend the compile step in
`application/compiler.py` if the plan needs new metadata.

### Add a repository column or table

1. Change `infrastructure/models.py` (SQLAlchemy 2 mapped classes on `Base`).
2. Generate a migration:
   `uv run --package flowforge alembic revision --autogenerate -m "describe change"`.
3. Update both the SQL adapter (`infrastructure/persistence/`) and the
   in-memory adapter (`infrastructure/repositories/`) so behavior stays
   consistent in development mode.
4. Update `docs/database.md` if the schema is user-visible.

### Add an API endpoint

1. Add Pydantic models to `presentation/api/schemas.py`.
2. Add the route to the relevant router under `presentation/api/`.
3. Gate it with `require_permission(...)` (see `domain/identity.py` for the
   permission enums) and add a `rate_limited(...)` dependency for public or
   login endpoints.
4. Register the router in `presentation/main.py` and add tests in
   `backend/tests/presentation/`.

## Writing tests

- Follow the existing suites: domain tests (pure, fast), application tests
  (compile/execute/events), infrastructure tests, presentation tests
  (HTTP layer end-to-end with the test client), and the SDK suite.
- Aim to keep coverage ≥ 95%; new branches need tests.
- Async tests are collected automatically (pytest-asyncio in auto mode). Do not
  construct async primitives (e.g. `asyncio.StreamReader`) in sync tests — run
  them in an event loop instead.
- Do not sleep to create a race. Drive the interleave: gate a node on an
  `asyncio.Event`, move a claim's visibility deadline into the past, or hold a
  database session open on its first write. Every concurrency suite here does
  one of those, which is why they fail for a reason rather than sometimes.

### What the default run does *not* cover

The suite runs entirely on substitutes: `fakeredis` for the Redis adapter and
SQLite for the SQL ones. Both are faithful enough for semantics and neither is
the thing that runs in production, so a handful of guarantees are executable
but unexecuted by default. They are marked `integration` and skip unless
pointed at a real service:

```bash
docker run --rm -p 6379:6379 redis:7-alpine
FLOWOS_TEST_REDIS_URL=redis://localhost:6379/15 uv run --package flowforge     pytest -m integration -q
```

What that closes, and nothing else does: the in-progress key's TTL being the
clock that ends a visibility window, and `WATCH` aborting an acknowledgment
that a competing claim overtook. What remains open either way: PostgreSQL —
the SQL adapters' concurrent writes are exercised against file-backed SQLite in
WAL mode with separate connections, which is a real race but not Postgres's
MVCC.

### Running the PostgreSQL and jepsen suites locally

Three more things become executable once a disposable PostgreSQL is
reachable, none of which the suite above touches:

- `backend/tests/jepsen` — checkpoint monotonicity and execution visibility
  proved against a real server, including killing it mid-write
  (`FLOWOS_TEST_DESTRUCTIVE=1` because these suites `SIGKILL` the process they
  are talking to; see `backend/tests/jepsen/conftest.py` for the full
  precondition list). The queue-durability half of that package instead needs
  Redis and its own systemd unit to kill.
- `backend/tests/infrastructure/test_arq_job_queue_integration.py` — the
  queue's ownership fence against a real Redis, not `fakeredis`.
- The SQL repository suites under `backend/tests/infrastructure`
  (`test_sql_*.py`, `test_db.py`) — parametrised to also run every case
  against PostgreSQL when a DSN is configured, in addition to the SQLite path
  every developer runs by default. Point `FLOWOS_TEST_POSTGRES_DSN` at the
  server and the extra `postgres`-parametrised cases collect alongside the
  `sqlite` ones; leave it unset and only `sqlite` collects, unchanged.

```bash
export FLOWOS_TEST_POSTGRES_DSN=postgresql+asyncpg://flowos:flowos@localhost:5432/flowos
export FLOWOS_TEST_REDIS_URL=redis://localhost:6379/0
export FLOWOS_TEST_DESTRUCTIVE=1

# Migrate the target database first — this is the only place the migration
# chain runs against real PostgreSQL rather than SQLite.
FLOWOS_DATABASE_URL="$FLOWOS_TEST_POSTGRES_DSN" uv run --package flowforge \
    alembic -c backend/alembic.ini upgrade head

uv run --package flowforge pytest -q backend/tests/jepsen \
    backend/tests/infrastructure/test_arq_job_queue_integration.py \
    backend/tests/infrastructure
```

`requires_postgres()`/`requires_redis()` (`backend/tests/jepsen/conftest.py`)
skip a whole module unless the configured DSN or URL is both set *and*
actually reachable (a short socket probe at collection time) — a bad target
skips instead of failing every dependent fixture with a raw connection error.

A second, narrower precondition applies only to the tests in
`test_queue_durability.py` that use the `redis_nemesis` fixture: killing and
reviving a server needs a controller, not just a reachable one. That
controller is `systemctl`, optionally reached through a prefix
(`FLOWOS_TEST_SYSTEMCTL`, default `wsl -u root --`, since these servers run in
WSL on this workstation). A Docker-run throwaway container or a plain CI
runner has no such unit to address, so those two tests skip with "fault
injection needs a controllable server" whenever the first token of that
prefix does not resolve on `PATH`, or `FLOWOS_TEST_SYSTEMCTL` is set to the
literal `none` — the explicit opt-out CI uses. `test_checkpoint_monotonicity.py`
and `test_execution_visibility.py` never touch a nemesis, so a missing
controller does not affect them either way; they run whenever PostgreSQL is
reachable.

### What CI runs

The `integration` job in `.github/workflows/ci.yml` runs after `quality-gates`
against `postgres:17-alpine` and `redis:7-alpine` service containers, with
`FLOWOS_TEST_SYSTEMCTL=none` set explicitly (there is no systemd unit behind a
service container for a nemesis to address). It runs `alembic upgrade head`
against the service Postgres, then the command above (jepsen, the arq Redis
integration suite, and the full `backend/tests/infrastructure` directory with
its PostgreSQL-parametrised cases included). Every jepsen and integration test
that only needs a reachable PostgreSQL or Redis still runs there; only the two
fault-injection tests in `test_queue_durability.py` skip, on purpose, with a
reason that says why. The rest of CI (`quality-gates`, `plugin-packaging`,
`frontend`, `live-integrations`) is unchanged and still runs on substitutes.

## Contribution workflow

1. Read [CONTRIBUTING.md](../CONTRIBUTING.md) and follow the
   [Code of Conduct](../CODE_OF_CONDUCT.md).
2. Branch from `main`, implement, and run **all** quality gates above.
3. Open a pull request; CI re-runs the Python gates.
4. Update `CHANGELOG.md` under `[Unreleased]` and the ROADMAP in the same
   commit as the feature they describe so the documents never drift.
5. Keep commits conventional-style (`fix(web): …`, `feat(engine): …`,
   `docs: …`).

## Where to look for help

- Architecture and terminology: [architecture.md](architecture.md)
- How runs work: [engine.md](engine.md)
- Writing nodes: [sdk.md](sdk.md) and `examples/reference_plugin`
- Endpoints and permissions: [api.md](api.md)
- Schema and migrations: [database.md](database.md)
- Running the stack: [deployment.md](deployment.md)
