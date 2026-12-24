<div align="center">

<img src="frontend/public/favicon.svg" width="112" alt="The FlowOS mark: a dark line, a tick and two dots on an amber tile">

<h1 align="center">FlowOS</h1>

**Draw a workflow, run it, and resume it from a checkpoint.**<br>
Self hosted, written in Python: the graph compiles into an execution plan, and each completed batch is checkpointed.

[![CI](https://img.shields.io/github/actions/workflow/status/Yasser-Ameur/flow-os/ci.yml?branch=main&label=CI&style=flat-square)](https://github.com/Yasser-Ameur/flow-os/actions/workflows/ci.yml)
[![Python 3.13+](https://img.shields.io/badge/python-3.13%2B-F2B532?style=flat-square)](backend/pyproject.toml)
[![License](https://img.shields.io/github/license/Yasser-Ameur/flow-os?style=flat-square&color=555555)](LICENSE)

[Features](#features) · [Try it](#try-it) · [How it works](#how-it-works) · [Extend it](#extend-it) · [Run it for real](#run-it-for-real) · [Status](#status) · [Contributing](#contributing)

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/assets/hero-dark.webp 1x, docs/assets/hero-dark@2x.webp 2x">
  <source media="(prefers-color-scheme: light)" srcset="docs/assets/hero-light.webp 1x, docs/assets/hero-light@2x.webp 2x">
  <img alt="The FlowOS editor with an order workflow of five nodes and the condition node open in the inspector, overlapped by the same workflow's finished run, its edges green and the skipped branch dimmed" src="docs/assets/hero-dark.webp" width="960">
</picture>

<sub>Captured from a development instance. The account and the order are invented by <a href="docs/assets/capture.mjs">the capture script</a>.</sub>

</div>

## Features

| You get | What it does |
|---|---|
| **A graph editor** | Drag nodes, connect them, put a condition on a route, and configure each node in a form or as JSON. |
| **Checkpoints** | A checkpoint follows every completed batch. A run started with `resume_from` on `POST /workflows/{id}/runs` continues from it. A job redelivered after a dead worker starts over and [repeats finished steps](backend/tests/application/test_worker_restart.py). |
| **A run you can read** | Each execution shows its graph, the routes taken, every node's latest output and its events, live when the worker runs inside the API process. |
| **Waits and schedules** | `core.wait` pauses for a webhook, a form, an interval or a date. Cron schedules carry their own timezone. |
| **Nodes and connectors** | 11 core nodes, and 11 operations for Slack, Discord, Telegram, GitHub, GitLab, SendGrid and Stripe, [each service a JSON file](docs/connectors.md). |
| **Plugins** | A node is a Python package. A plugin can run in its own process, so a crash in it does not take the API down. |
| **Guarded operations** | Roles (`viewer`, `operator`, `admin`), an audit log, credentials encrypted in the database, OAuth2, and outbound requests that [refuse private addresses](backend/tests/infrastructure/test_ssrf_guard.py) unless an operator allows the host. |

## Try it

You need Git, [uv](https://docs.astral.sh/uv) and Node 22.12 or newer. Development mode has no database to install: everything, credentials included, sits unencrypted in memory and is lost on restart.

**1. Start the API**

```bash
git clone --recurse-submodules https://github.com/Yasser-Ameur/flow-os.git
cd flow-os
uv sync --all-packages
uv run --package flowforge uvicorn flowforge.presentation.main:app --port 8000
```

**2. Start the editor**, in a second terminal from the same folder

```bash
cd frontend
npm install
npm run dev
```

**3. Open `http://localhost:5173`**, create the first administrator, then press **New workflow**. **Run** sends a payload, and the execution page streams what happens.

<div align="center">
<img alt="Five scenes of one task: the workflow list, the Order gate example open in the editor, the run dialog, the finished run with its graph and events, and the list of executions with one paused" src="docs/assets/demo.gif" width="820">
<br><sub>Open a workflow, run it, read the run, and find a release gate waiting on an operator.</sub>
</div>

<details>
<summary><b>The same thing with curl</b></summary>

<br>

Run these in bash (Git Bash on Windows) from the `flow-os` folder, against a fresh instance. The API reference is at `http://localhost:8000/docs`, and [docs/api.md](docs/api.md) walks it.

```bash
curl -s -X POST http://localhost:8000/auth/bootstrap -H 'content-type: application/json' \
  -d '{"email":"ops@flowos.example","password":"frontier tick checkpoint 4"}'

curl -s -X POST http://localhost:8000/auth/login -H 'content-type: application/json' \
  -d '{"email":"ops@flowos.example","password":"frontier tick checkpoint 4"}'
# copy "token" from the answer
TOKEN=...

curl -s -X POST http://localhost:8000/workflows -H "authorization: Bearer $TOKEN" \
  -H 'content-type: application/json' -d @examples/workflows/hello.json
# {"id":"f907f3f9-...","name":"Hello template","version":1,...}
WORKFLOW_ID=...

curl -s -X POST http://localhost:8000/workflows/$WORKFLOW_ID/runs -H "authorization: Bearer $TOKEN" \
  -H 'content-type: application/json' -d '{"payload":{"user":"Grace"}}'
# {"job_id":"...","workflow_id":"...","execution_id":"72627bcf-...","status":"queued"}
EXECUTION_ID=...

curl -s http://localhost:8000/executions/$EXECUTION_ID -H "authorization: Bearer $TOKEN"
```

An execution ends as `succeeded`, `failed` or `cancelled`, or waits as `paused`. Webhooks at `/webhooks/{id}` start a workflow from outside. An update must name the version you edited, so a stale edit gets `409`.

</details>

## How it works

A saved workflow is validated. When a job is picked up, it is compiled into an immutable plan of batches in topological order ([compiler.py](backend/src/flowforge/application/compiler.py)), and the [executor](backend/src/flowforge/application/executor.py) walks them.

```mermaid
flowchart TB
    editor["Editor<br/>React and XYFlow"] --> api["API<br/>FastAPI"]
    api --> queue["Job queue<br/>memory, or ARQ on Redis"]
    queue --> worker["Worker<br/>compiles, then executes"]
    worker --> nodes["Nodes and plugins"]
    worker --> store[("Checkpoints<br/>memory, or PostgreSQL")]
    api -->|live events, if the worker runs in the API| editor
```

Delivery is at least once, so steps can run twice, HTTP POST and email included:

- **A worker dies.** The redelivered job starts over. A `resume_from` run continues from the checkpoint, but it is a separate job and does not remove the redelivery.
- **A run outlasts 60 seconds.** The queue claim is never renewed, the late acknowledgment is refused, and the job is delivered again from the start, every time.

`UNKNOWN` covers only an answer lost inside a live run, from a node that is unsafe to repeat. It does not stop either repeat. [docs/failure-semantics.md](docs/failure-semantics.md) has the rest of the contract.

<details>
<summary><b>Promises, and the test that keeps each</b></summary>

<br>

| Promise | Test |
|---|---|
| A `resume_from` run continues from the last checkpoint after a worker crash | [test_scheduler.py](backend/tests/application/test_scheduler.py) `test_resume_continues_after_worker_crash` |
| A crash before the acknowledgment redelivers the job; a crash after it does not | [test_worker_restart.py](backend/tests/application/test_worker_restart.py) |
| A resumed run never reuses a sequence number | [test_scheduler.py](backend/tests/application/test_scheduler.py) `test_repeated_resume_never_reuses_schedule_sequence` |
| Concurrent checkpoints cannot disagree about the workflow version | [test_checkpoint_monotonicity.py](backend/tests/jepsen/test_checkpoint_monotonicity.py) |
| No acknowledged enqueue is lost when Redis fsyncs and is then killed | [test_queue_durability.py](backend/tests/jepsen/test_queue_durability.py) |
| A failed run starts its error workflow once | [test_error_workflows.py](backend/tests/application/test_error_workflows.py) |
| Concurrent OAuth2 refreshes agree on one winner | [test_oauth2.py](backend/tests/application/test_oauth2.py) |

The crash suites under `backend/tests/jepsen` drop tables and kill servers. They run only against a disposable database, which the CI `integration` job creates.

</details>

The backend is four layers, dependencies pointing inward: `domain`, `application`, `infrastructure`, `presentation` ([docs/architecture.md](docs/architecture.md)).

## Extend it

A node is a Python package that publishes `flowforge.nodes` entry points against an [SDK](sdk) with no dependency on the engine. This scaffolds one and runs its tests:

```bash
uv run --package flowforge python -m flowforge.cli.plugin init ./my-plugin --namespace acme
uv run --package flowforge pytest my-plugin
```

[docs/plugins.md](docs/plugins.md) covers discovery, isolation and permissions, [docs/sdk.md](docs/sdk.md) the node API, and [examples/reference_plugin](examples/reference_plugin) shows the pattern in one file.

## Run it for real

Any `FLOWOS_ENV` other than `development` selects PostgreSQL and Redis. [docker-compose.yml](docker-compose.yml) builds the API, a worker, PostgreSQL 17 and Redis 7, and [docs/deployment.md](docs/deployment.md) is the guide. A worker can also run on its own: `uv run --package flowforge flowforge worker`. Its events then do not reach the editor live.

> [!WARNING]
> The Compose file is for development only, not for a reachable host. It publishes PostgreSQL (password `flowos`), Redis (no password) and the API on all interfaces, sets no `FLOWOS_TOKEN_SECRET` so tokens are signed with a public default, and ships a committed encryption key. It also builds MiniGoogle from the submodule.

`/health/live` and `/health/ready` answer probes, Prometheus scrapes `/metrics`, and traces go to an OTLP endpoint when one is set.

<details>
<summary><b>Settings</b></summary>

<br>

| Variable | Default | Purpose |
|---|---|---|
| `FLOWOS_ENV` | `development` | Anything else selects the SQL and Redis adapters |
| `FLOWOS_DATABASE_URL` | unset | Async SQLAlchemy URL, `postgresql+asyncpg://...` in production |
| `FLOWOS_REDIS_URL` | unset | Redis behind the job queue and the shared rate limits |
| `FLOWOS_TOKEN_SECRET` | a development default | Signs bearer tokens; set a strong value in production |
| `FLOWOS_SECRET_ENCRYPTION_KEY` | unset | Fernet key for credentials at rest; required outside development |
| `FLOWOS_START_WORKER` | `true` | Whether the API process also runs the worker |
| `FLOWOS_EXECUTION_RETENTION_DAYS` | `30` | Older finished executions are pruned; `0` disables |
| `FLOWOS_EXECUTION_RETENTION_MAX` | `10000` | Finished executions beyond this are pruned, oldest first |
| `FLOWOS_PLUGIN_DIRECTORIES` | unset | Restricts plugin discovery to these folders |
| `FLOWOS_OTEL_ENDPOINT` | unset | OTLP/HTTP collector for traces |
| `FLOWOS_LOG_FORMAT` | `console` | `console` or `json` |
| `FLOWOS_PUBLIC_URL` | `http://localhost:5173` | The editor's address, used in OAuth2 redirects |

</details>

On Windows, start the API without `--reload` when process plugins are enabled ([docs/developer.md](docs/developer.md)).

## Status

| Tested | Not tested |
|---|---|
| 2188 backend tests pass and 25 are skipped on Windows without live services | The Docker Compose stack has not been run for this README |
| CI fails under 95 percent coverage and runs PostgreSQL, Redis and crash suites | The live MiniGoogle, NotiFly and Pulse suites, which skip without those services, in CI too |
| 155 editor unit tests, and Playwright specs in [CI](.github/workflows/ci.yml) | No speed or load figures are published |

```bash
uv run --package flowforge ruff check .
uv run --package flowforge ruff format --check .
uv run --package flowforge mypy
uv run --package flowforge pytest -q
```

The editor has `npm run lint`, `npm test`, `npm run build` and `npm run e2e` in `frontend/`.

## Contributing

Read [CONTRIBUTING.md](CONTRIBUTING.md) and the [Code of Conduct](CODE_OF_CONDUCT.md) before an issue or a pull request. Report a vulnerability through [SECURITY.md](SECURITY.md), not a public issue. The visual identity is in [DESIGN.md](DESIGN.md) and the releases are in the [changelog](CHANGELOG.md).

## License

[MIT](LICENSE).
