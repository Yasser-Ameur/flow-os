# Contributing to FlowForge

Thanks for your interest in FlowForge! This project aims to be a production-grade
workflow automation platform with clean architecture, rigorous testing, and a healthy
community. The guidelines below keep the codebase consistent, reviewable, and shippable.

Please also read our [Code of Conduct](CODE_OF_CONDUCT.md).

## Table of contents

- [Ways to contribute](#ways-to-contribute)
- [Development environment](#development-environment)
- [Repository layout](#repository-layout)
- [Architecture rules](#architecture-rules)
- [Code quality gates](#code-quality-gates)
- [Testing](#testing)
- [Commit conventions](#commit-conventions)
- [Pull request process](#pull-request-process)
- [Documentation](#documentation)

## Ways to contribute

- Report bugs and request features via [issues](https://github.com/Yasser-Ameur-Dev/flowforge/issues).
- Fix bugs, add features, and improve tests via pull requests.
- Improve documentation in `docs/` and the repository guides.
- Review open pull requests and answer questions in issues.
- Write plugin nodes with the `flowforge-sdk` and share them as examples.

## Development environment

Prerequisites:

- Python 3.13+
- [uv](https://docs.astral.sh/uv/) — package and environment manager
- Node.js 20+ and npm
- Docker with Docker Compose (for PostgreSQL, Redis, and integration tests)

Setup:

```bash
git clone https://github.com/Yasser-Ameur-Dev/flowforge.git
cd flowforge
uv sync --all-packages          # install backend + SDK dependencies
docker compose up -d postgres redis
make migrate                     # apply Alembic migrations
make dev-api                     # run the API (http://localhost:8000)
```

Frontend (in a second terminal):

```bash
cd frontend
npm install
npm run dev
```

## Repository layout

```
backend/       # Python service (Clean Architecture)
sdk/           # flowforge-sdk plugin package
frontend/      # React + TypeScript web app
docs/          # project documentation
examples/      # sample workflows and reference plugin
```

## Architecture rules

FlowForge follows Clean Architecture with a strict dependency rule:

```
domain/         pure Python (stdlib only) — no framework imports
application/    use cases, ports, orchestration — depends only on domain
infrastructure/ adapters (SQLAlchemy, ARQ, Redis, JWT, Fernet) — implements ports
presentation/   FastAPI routers, WebSockets, composition root
```

These rules are non-negotiable:

1. `domain/` may import only `dataclasses`, `typing`, `abc`, `Enum`, `collections`,
   `math`, and the standard library. No Pydantic, no SQLAlchemy, no FastAPI, no Redis.
2. Business logic never imports a framework. Infrastructure implements application ports.
3. The execution engine depends on the `JobQueue` port, never on ARQ directly.
4. The executor only publishes events; it never writes to audit logs, WebSockets,
   metrics, or tracing directly.

If your change would violate the dependency rule, stop and reconsider the design.
A framework import in the wrong layer is a design smell, not a quick fix.

## Code quality gates

Every commit must pass all of the following before it is considered complete:

```bash
uv run ruff format --check       # formatting (100%)
uv run ruff check                # linting (zero warnings)
uv run mypy --strict src         # strict type checking
uv run pytest --cov --cov-fail-under=95
cd frontend && npx tsc --noEmit   # frontend type check
cd frontend && npm run lint       # frontend lint
cd frontend && npm run build      # frontend production build
```

There is a `make check` target that runs the backend gates in one command.

## Testing

- Use `pytest` with `pytest-asyncio`.
- Factories are defined with `factory_boy` in `backend/tests/factories.py`.
- Default unit tests use an in-memory SQLite database and `fakeredis` so they run
  without Docker.
- Tests that require PostgreSQL/Redis are marked `@pytest.mark.integration` and run
  only in CI or with `make test-integration`.
- Coverage target is **95%+**. A commit that reduces coverage will not be merged.

## Commit conventions

FlowForge uses [Conventional Commits](https://www.conventionalcommits.org/).

```
<type>(<scope>): <subject>
```

Common types: `feat`, `fix`, `refactor`, `docs`, `test`, `chore`, `perf`, `build`, `ci`.

Rules for every commit:

- **Atomic.** One logical change per commit. No giant commits.
- **Buildable.** The project compiles and all checks pass at that commit.
- **Tested.** New behavior ships with tests.
- **Documented.** Update the relevant docs and `ROADMAP.md` when scope changes.

Examples:

```
feat(execution): implement DAG compiler
fix(graph): detect cyclic dependencies
refactor(executor): isolate retry strategy
docs(engine): explain execution lifecycle
test(graph): cover cycle detection
chore(ci): add GitHub Actions
```

## Pull request process

1. Branch from `main`: `git checkout -b feat/your-feature`.
2. Implement your change with tests, following the [architecture rules](#architecture-rules).
3. Run the [quality gates](#code-quality-gates) locally.
4. Push and open a pull request against `main`.
5. In the PR description, summarize the change, why it is needed, and how it was tested.
6. Address review feedback. Rebase or merge `main` as needed — do not squash on your branch
   until review is complete so reviewers can see the commit history.
7. Once approved, the maintainers merge your PR (typically a squash merge, with the
   Conventional Commit message preserved).

## Documentation

- Keep `docs/` in sync with the implementation — update it in the same PR as the feature.
- Keep the implementation status table in `README.md` and `ROADMAP.md` current.
- Prefer short, focused documents over long ones. Use diagrams where they clarify design.

## Questions?

Open a [discussion](https://github.com/Yasser-Ameur-Dev/flowforge/discussions) or reach
out via the project issues. Maintainers and contributors will do their best to help.
