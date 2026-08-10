# Examples

Sample workflows and a reference plugin demonstrating FlowOS. Import the
workflows with `POST /workflows` and trigger them with
`POST /workflows/{id}/runs` (see [docs/api.md](../docs/api.md) for the full
API, including authentication).

## `workflows/`

| File                     | What it shows                                                              |
| ------------------------ | -------------------------------------------------------------------------- |
| `hello.json`             | Minimal starter: `core.constant` seeds data, `core.template` renders it.   |
| `order_gate.json`        | Conditional branch: `core.condition` gates two downstream paths; the large order is confirmed, the small order fails with `core.fail`. Includes a parallel branch (`greeting`) and cross-branch data reuse. |
| `http_request.json`      | Outbound HTTP: `core.http.request` fetches a URL supplied by a constant node and a template reports the status. |
| `minigoogle_search.json` | Search integration: `mini.google.search` queries a MiniGoogle instance and a `core.condition` branches on whether results came back. |
| `notifly_notification.json` | Notification integration: `notifly.send` sends through NotiFly, `notifly.poll` waits for a terminal status, and a `core.condition` branches on delivery. |
| `pulse_publish_consume.json` | Broker integration: `pulse.create_topic`, `pulse.publish`, and `pulse.consume` round-trip messages through a Pulse broker; a `core.condition` branches on whether records came back. |

### Running the order gate

```bash
# create the workflow
curl -X POST http://localhost:8000/workflows \
  -H 'Authorization: Bearer <token>' -H 'Content-Type: application/json' \
  --data @examples/workflows/order_gate.json

# happy path (amount 120 >= 100): the confirm template runs
curl -X POST http://localhost:8000/workflows/<id>/runs \
  -H 'Authorization: Bearer <token>' -H 'Content-Type: application/json' \
  -d '{"payload": {"user": "Grace"}}'

# reject path: run the same workflow with the seed amount lowered to 50 and
# watch the execution fail with "Order too small."
```

Watch the live run over the WebSocket:
`ws://localhost:8000/ws/executions/{execution_id}?token=<token>`.

### Graph of `order_gate.json`

```
                 ┌──────────┐
   payload ─────►│  seed    │──► pace ──► greeting (parallel)
   {user}        │ constant │      │
                 └──────────┘      ▼
                                   gate (input.amount >= 100)
                                  /  \
                    result==true /    \ result==false
                                ▼      ▼
                             confirm   reject (core.fail)
```

- `seed` emits `{ amount: 120, name: "World" }`.
- `pace` (`core.delay`) sleeps 1 s and passes inputs through, so both
  downstream branches run in the same batch.
- `greeting` renders `Hello, $name - $workflow.user!`.
- `gate` evaluates `input.amount >= 100` and emits `result`.
- `confirm` is reached when `output.result == true` (edge condition) and has a
  second incoming edge from `seed` so `$amount` resolves directly.
- `reject` is a `core.fail` reached when `output.result == false`.

## `reference_plugin/`

A standalone, installable plugin package demonstrating the SDK patterns:
a frozen `NodeManifest`, config/input validation that returns
`NodeResult.failure` on bad input, and stateless async `run` methods. It ships
two node types: `flowos.demo.sum` and `flowos.demo.uppercase`.

```bash
# install the plugin into the backend environment
uv pip install -e examples/reference_plugin

# restart the API; the nodes now appear in the registry
curl http://localhost:8000/nodes -H 'Authorization: Bearer <token>'
```

Use them in a workflow with `node_type: "flowos.demo.sum"` /
`"flowos.demo.uppercase"`. See [docs/sdk.md](../docs/sdk.md) for the full SDK
guide.

## `minigoogle_nodes/`

A uv workspace member plugin exposing MiniGoogle as workflow nodes
(`mini.google.search`, `mini.google.suggest`, `mini.google.stats`,
`mini.google.crawl`). It is installed automatically by `uv sync` and inside
the Docker image; restart the backend after installing and the nodes appear
in the registry.

```bash
# point the plugin at a MiniGoogle instance (optional; defaults to localhost)
$env:MINIGOOGLE_URL = "http://localhost:8080"

curl http://localhost:8000/nodes -H 'Authorization: Bearer <token>'
```

See [docs/minigoogle.md](../docs/minigoogle.md) for the full integration
guide, including the Docker Compose setup (`docker compose up` runs MiniGoogle
on port `8080`).

## `notifly_nodes/`

A uv workspace member plugin exposing NotiFly as workflow nodes
(`notifly.send`, `notifly.poll`, `notifly.cancel`, `notifly.preview`). It is
installed automatically by `uv sync` and inside the Docker image; restart the
backend after installing and the nodes appear in the registry.

```bash
# point the plugin at a NotiFly instance (optional; defaults to localhost)
$env:NOTIFLY_URL = "http://localhost:8000"

curl http://localhost:8000/nodes -H 'Authorization: Bearer <token>'
```

See [docs/notifly.md](../docs/notifly.md) for the full integration guide,
including local setup (alembic migrations + uvicorn) and the live integration
tests.

## `pulse_nodes/`

A uv workspace member plugin exposing [Pulse](https://github.com/anomalyco/pulse)
as workflow nodes (`pulse.broker_info`, `pulse.create_topic`, `pulse.publish`,
`pulse.consume`). It is installed automatically by `uv sync` and inside the
Docker image; restart the backend after installing and the nodes appear in the
registry.

```bash
# point the plugin at a Pulse broker (optional; defaults to 127.0.0.1:9090)
$env:PULSE_ADDR = "127.0.0.1:9090"

curl http://localhost:8000/nodes -H 'Authorization: Bearer <token>'
```

See [docs/pulse.md](../docs/pulse.md) for the full integration guide, including
building the Go broker and the environment-gated live integration tests.
