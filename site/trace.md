# Landing page claim trace

One row per claim on `site/index.html`. Numbers are from commands run on
2026-09-02 on the development machine; paths are relative to the repo root.

| Claim | Evidence |
| --- | --- |
| Version 0.4.0 | `backend/pyproject.toml:3`, `backend/src/flowforge/__init__.py:17`, `frontend/package.json:4`, `CHANGELOG.md:10` |
| Compiles a visual graph into an ordered execution plan | `backend/src/flowforge/application/compiler.py:105` `class CompiledExecutionPlan`, attribute `batches`; `backend/tests/application/test_compiler.py:105` `test_compile_batches_diamond` |
| The executor walks the batches and never reads the JSON again | `backend/src/flowforge/application/executor.py:191` takes `plan: CompiledExecutionPlan`; `:306` `for batch in self._plan.batches` |
| Checkpoints every step; resumes after the worker dies | `backend/tests/application/test_scheduler.py:659` `test_resume_continues_after_worker_crash`; `backend/tests/application/test_worker_restart.py:342`, `:367` |
| Dense `schedule_sequence`; a resumed run never reuses one | `backend/tests/application/test_scheduler.py:706` `test_repeated_resume_never_reuses_schedule_sequence` |
| Stale worker's late write refused by the ordering mark | `backend/tests/jepsen/test_checkpoint_monotonicity.py:281`, `:321` |
| 2,188 backend tests, 155 editor tests | `uv run --package flowforge pytest -q -p no:cacheprovider -rs`, the last run before the commit: `2188 passed, 25 skipped, 11118 warnings in 138.52s`, every skip a missing Redis, PostgreSQL, MiniGoogle, NotiFly or Pulse; `npm test`: `Tests 155 passed (155)` |
| CI kills its own PostgreSQL and Redis mid-run | `.github/workflows/ci.yml:69-188` `integration` job, `docker run` containers and `FLOWOS_TEST_*_CONTROLLER=docker:...` |
| Coverage floor 95%, mypy strict | `.github/workflows/ci.yml:67` `coverage report --fail-under=95`; `Makefile:32-33`; mypy in `ci.yml:54-61` |
| MIT | `LICENSE:1` |
| Execution ruler: seed, pace, greeting, gate, confirm, reject skipped, succeeded | Node names and count from the compile and JSON commands in the Counts table below; the kill and resume from the test run quoted there. The ruler carries no execution id: it is the scenario the tests assert drawn over the example's nodes, not a captured run. |
| Graph nodes and node types in the plan panel | `examples/workflows/order_gate.json` (six nodes, six edges) |
| Workflows are versioned; deploy needs the version you edited | `backend/src/flowforge/presentation/api/schemas.py` `expected_version` on `WorkflowUpdate`; catalogue note dated 2026-08-19: PUT performs atomic CAS and returns 409 `version_mismatch` |
| Events stream over a websocket and replay after restart | `backend/src/flowforge/presentation/main.py:559` `streams_router`; `backend/tests/jepsen/test_execution_visibility.py`; catalogue note dated 2026-08-20: `execution_event_history` table, migration `d84f1a9c2e70` |
| Editor screenshot | `site/assets/editor-dark.png`, written by `docs/assets/capture.mjs` (it copies its own `hero-dark.png` there); `site/assets/SOURCE.md` names the producer beside the image; 1280 by 800, 116 KB |
| Guarantees table, each row | The test files linked in the row; names confirmed by grep this session: `test_scheduler.py:659`, `:706`; `test_worker_restart.py:342`, `:367`; `jepsen/test_checkpoint_monotonicity.py:321`; `jepsen/test_queue_durability.py:285`; `test_error_workflows.py:73`, `:124`; `test_ssrf_guard.py:14-24`; `test_oauth2.py:491` |
| Four rounds of adversarial review found defects behind green suites | Catalogue notes for FlowOS dated 2026-08-21 (two cycles), 2026-08-22 and 2026-09-02, each listing the defects found |
| 11 core nodes | `backend/pyproject.toml:34-45`, `[project.entry-points."flowforge.nodes"]` |
| 11 connector operations, 7 services | `backend/src/flowforge/connectors/{slack,discord,telegram,github,gitlab,sendgrid,stripe}.json`; `backend/pyproject.toml:48-58` |
| Four wait modes, single-use resume token | `backend/src/flowforge/infrastructure/nodes/wait.py:52` `WAIT_MODES`; migration `a1c2e4f68b09_add_execution_wait_deadline_and_resume_token.py` |
| Cron schedules with a timezone per schedule, CAS dispatcher | `backend/src/flowforge/domain/schedule.py:26` `_next_occurrence(cron, timezone, after)`; catalogue note dated 2026-09-02 on the compare-and-swap dispatcher |
| Error workflows, retention by age and count | `backend/tests/application/test_error_workflows.py:73`; `backend/tests/application/test_retention.py:25`, `:43` |
| OAuth2 client credentials and authorization code with PKCE | `backend/tests/presentation/test_oauth2_endpoints.py:88` `test_authorize_returns_pkce_authorization_url`; `backend/tests/application/test_oauth2.py:362-541`; catalogue notes for 0.2.0 (client credentials) and 0.3.0 (authorization code) |
| `flowforge worker`, `FLOWOS_START_WORKER` | `backend/src/flowforge/cli/worker.py:77`; `.env.example` `FLOWOS_START_WORKER` |
| Readiness, metrics, traces, audit, RBAC three roles | `backend/src/flowforge/presentation/api/health.py:31`; `observability.py:15`; `main.py:548` `audit_router`; `backend/src/flowforge/domain/identity.py:37-42` |
| Every node is a plugin; SDK has no dependency on the engine; own process | `sdk/src/flowforge_sdk/node.py:743` `class BaseNode`; `examples/reference_plugin/src/flowos_demo_nodes/nodes.py` docstring; API log this session: `plugin ...: starting process for capability flowos.demo` |
| `flowforge plugin init ./my-plugin --namespace acme` | `backend/src/flowforge/cli/plugin.py:330-337` |
| SumNode source | `examples/reference_plugin/src/flowos_demo_nodes/nodes.py:19-49`, trimmed of two validation lines and the description field |
| Run-it commands | Fresh clone this session into a scratch directory: `git clone --recurse-submodules`, `uv sync --all-packages`, uvicorn on port 8002, `/health/live` 200, `/docs` 200 |
| Python 3.13, uv, Node | `backend/pyproject.toml:5` `requires-python = ">=3.13"`; `.github/workflows/ci.yml:279` `node-version: '22'` |

## Slop pass

The one move no competitor page could copy without looking like a clone: the
hero is an execution ruler, drawn from the engine's own `schedule_sequence`,
that shows a worker being killed after checkpoint 04 and the run resuming
from it. None of the ten surveyed workflow pages shows a failure in the hero,
a checkpoint timeline, or the compiled plan; they show a canvas, code, or an
illustration. Reflexes removed while writing: a customer logo wall (there are
no customers), a testimonial block (none exist), a GitHub star count (under a
thousand), a "Start free" button, a glowing node-graph illustration, a
gradient on the hero, and a three-card feature grid. What stayed: the plain
frame around the real screenshot, the guarantees table, and the amber that
means running everywhere in the product.

## Run-it commands, both blocks

| Command | Evidence |
| --- | --- |
| `uv run --package flowforge uvicorn flowforge.presentation.main:app --port 8000` | Fresh clone this session, run with `--port 8002` because 8000 was reserved for another session's server; `/health/live` and `/docs` returned 200. Same command, same flags, one port number. |
| `cd frontend && npm install && npm run dev`, editor at `http://localhost:5173` | Run this session in the fresh clone under the scratch directory: `npm install` completed, `npm run dev -- --port 5175` served the editor and returned 200 on `/`. Output: `added 127 packages in 12s`, `VITE v8.2.0 ready in 959 ms`, `Local: http://localhost:5175/`. Same command, one port flag added because 5173 and 5174 were held by other dev servers on this machine; 5173 is Vite's default when no port is given (`frontend/vite.config.ts` sets none) and the port CI binds explicitly (`.github/workflows/ci.yml:364` `npm run dev -- --host 127.0.0.1 --port 5173`). |

## Counts, from commands run this session

| Number | Command and output |
| --- | --- |
| 11 core nodes | `python -c "import tomllib; ep=tomllib.load(open('backend/pyproject.toml','rb'))['project']['entry-points']['flowforge.nodes']; print(len([k for k in ep if k.startswith('core.')]))"` printed `11` |
| 11 connector operations, 7 services | The same script on the non-`core.` keys printed `11` and `['discord', 'github', 'gitlab', 'sendgrid', 'slack', 'stripe', 'telegram']`; `ls backend/src/flowforge/connectors/*.json \| wc -l` printed `7` |
| Four wait modes | `grep -n "WAIT_MODES: frozenset" backend/src/flowforge/infrastructure/nodes/wait.py` printed line 52: `WAIT_MODES: frozenset[str] = frozenset({"webhook", "form", "interval", "at"})` |
| Plugin scaffold command | `uv run --package flowforge python -m flowforge.cli.plugin init <scratch>\my-plugin --namespace acme` this session printed the "Next:" block and created `src`, `tests`, `pyproject.toml`. The `flowforge` console script form failed here with `os error 4551`, an application-control policy on this machine, so the page shows the module form. |
| `cd my-plugin && pytest` | Run this session in the scaffolded plugin with the FlowOS environment: `3 passed, 19 warnings in 0.50s` |
| Coverage floor 95%, mypy strict | `grep -n "fail-under" .github/workflows/ci.yml` printed `67:        run: uv run --package flowforge coverage report --fail-under=95`; `grep -n "mypy" .github/workflows/ci.yml` printed `61:        run: uv run --package flowforge mypy;` |
| Python 3.13 | `grep -n "requires-python" backend/pyproject.toml` printed `5:requires-python = ">=3.13"` |
| Node 22 | `grep -n "node-version" .github/workflows/ci.yml` printed `279:          node-version: '22'` |
| Ruler: nodes seed, pace, greeting, gate, confirm, reject; "nodes 6" | `python -c "import json;d=json.load(open('examples/workflows/order_gate.json'));print(len(d['nodes']), [n['name'] for n in d['nodes']])"` printed `6 ['seed', 'pace', 'greeting', 'gate', 'confirm', 'reject']` |
| Ruler: sequence 00 to 07, worker killed after 04, resumed from 04, no reused sequence | `uv run --package flowforge pytest -q -p no:cacheprovider backend/tests/application/test_scheduler.py -k "resume_continues_after_worker_crash or repeated_resume_never_reuses_schedule_sequence"` printed `2 passed, 27 deselected, 19 warnings in 0.27s`. The ruler draws that scenario over the Order gate's nodes; the caption says so. Sequence numbers are the dense per-delivery order the tests assert, one per step drawn, not a captured run. |
| Three roles | `sed -n 37,42p backend/src/flowforge/domain/identity.py` printed `class Role(StrEnum): ... VIEWER = "viewer" OPERATOR = "operator" ADMIN = "admin"` |
| 0.4.0 | `grep -n '^version' backend/pyproject.toml` printed `3:version = "0.4.0"` |
| Plan panel: workflow_name Order gate, version 1, nodes 6, batches 0 [seed] 1 [pace] 2 [greeting, gate] 3 [confirm, reject], loops (), policies None, max_duration None | `uv run --package flowforge python compile_order_gate.py` this session (the script builds `Workflow.create` from `examples/workflows/order_gate.json` and calls `compile_workflow`) printed: `workflow_name Order gate version 1 nodes 6`, `batch 0 ['seed']`, `batch 1 ['pace']`, `batch 2 ['greeting', 'gate']`, `batch 3 ['confirm', 'reject']`, `loops () retry None timeout None max_duration None` |
| Fourteen `FLOWOS_*` settings | `sed -n 62,75p backend/src/flowforge/config.py` prints the fourteen settings fields, `env` through `public_url` (`wc -l` on that range printed `14`); each is read from `FLOWOS_<NAME>` per `docs/deployment.md:6-8` |
