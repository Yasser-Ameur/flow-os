# Plugin SDK

FlowOS nodes are plugins. Every node type — including the bundled core nodes —
is a plain Python class that subclasses `BaseNode` from the `flowforge-sdk`
package and is discovered by the core through `importlib.metadata` entry
points. This guide shows how to write, package, and register a node.

## The public surface

`flowforge-sdk` is the entire plugin API and has **zero dependencies** — it
never imports core modules. The package is `flowforge_sdk` (the historical
distribution name `flowforge-sdk` is kept for compatibility). Exports:

```python
from flowforge_sdk import BaseNode, NodeContext, NodeManifest, NodeOutcome, NodeResult
```

### `NodeManifest`

Static metadata describing the node type. The core uses it for the registry
(`GET /nodes`) and the editor palette.

| Field          | Type                        | Meaning                                             |
| -------------- | --------------------------- | --------------------------------------------------- |
| `node_type`    | `str`                       | Globally unique key, e.g. `"acme.summarize"`.       |
| `display_name` | `str`                       | Human-readable name shown in the editor.            |
| `description`  | `str` (default `""`)        | Short explanation of what the node does.            |
| `category`     | `str` (default `"core"`)    | Palette grouping.                                   |
| `icon`         | `str` (default `""`)        | Optional icon identifier.                           |
| `version`      | `str` (default `"1.0.0"`)   | Semver-ish implementation version.                  |
| `input_keys`   | `tuple[str, ...]`           | Enumerated input names the node consumes.           |
| `output_keys`  | `tuple[str, ...]`           | Enumerated output names the node produces.          |
| `config_schema`| `Mapping` (default `{}`)    | JSON-schema-like description of accepted config.    |
| `required_credentials` | `tuple[CredentialRequirementSpec, ...]` (default `()`) | Credentials the engine must resolve before the node runs. |

`node_type` and `display_name` must not be blank.

Declaring `required_credentials` opts the node into engine credential
resolution. Each `CredentialRequirementSpec` names the stored credential, its
type, an optional purpose string, and the scopes (payload keys) the node may
see. At run time the engine resolves each requirement against the workflow's
stored credentials, honoring the workflow-level `config["credential"]`
convention (a string names one stored credential; a mapping names one per
requirement; absent uses the requirement's own `name`), and injects the scoped
payload into `context.credentials`. Secrets are never written to checkpoints,
outputs, or audit records.

### `NodeContext`

Everything a node needs to execute one attempt. Nodes are stateless — all
input arrives through this frozen value object, reconstructed for every attempt.

| Field              | Type                          | Meaning                                                   |
| ------------------ | ----------------------------- | --------------------------------------------------------- |
| `workflow_id`      | `UUID`                        | The running workflow.                                     |
| `execution_id`     | `UUID`                        | This run.                                                 |
| `node_id`          | `str`                         | This node's id within the workflow.                       |
| `node_name`        | `str`                         | Human-readable node name.                                 |
| `attempt`          | `int`                         | One-based attempt number (`1` is the first run).          |
| `config`           | `Mapping[str, object]`        | The node's configuration from the workflow definition.    |
| `credentials`      | `Mapping[str, Mapping[str, str]]` | Scoped credential payloads resolved by the engine, keyed by requirement name. |
| `inputs`           | `Mapping[str, object]`        | Resolved upstream outputs, keyed by source node id.       |
| `workflow_inputs`  | `Mapping[str, object]`        | The run payload (`workflow` in expressions).              |

`config`, `inputs`, and `workflow_inputs` are exposed as immutable proxies.
Configuration strings are interpolated by the engine before `run`, so they may
contain `{{ workflow.key }}` placeholders resolved from run data. Nodes without
declared credential requirements receive an empty `credentials` mapping.

### `NodeResult`

The outcome of a single run: a success with outputs, a failure with an error
message, or a suspension that pauses the run until a caller resumes it:

```python
NodeResult.success({"total": 42})
NodeResult.failure("upstream service unreachable")
NodeResult.suspend(reason="waiting for manager approval")
```

`NodeResult.succeeded` is `True` when there is no error — unrelated to
`suspended`, which is `True` only for a result built with `suspend()`. A
suspended result carries no `outputs` and no `error`; see `core.wait` below
and [the engine guide](engine.md#pause-and-resume) for what happens to the run.

## Writing a node

A node subclasses `BaseNode`, declares a `manifest`, and implements
`async def run(self, context: NodeContext) -> NodeResult`:

```python
from flowforge_sdk import BaseNode, NodeContext, NodeManifest, NodeResult


class SumNode(BaseNode):
    manifest = NodeManifest(
        node_type="acme.sum",
        display_name="Sum",
        description="Sums a list of numbers from the run payload.",
        category="acme",
        icon="sum",
        version="1.0.0",
        input_keys=("numbers",),
        output_keys=("total",),
        config_schema={
            "input_key": {
                "type": "string",
                "description": "Payload key holding the list of numbers.",
            }
        },
    )

    async def run(self, context: NodeContext) -> NodeResult:
        key = context.config.get("input_key")
        if not isinstance(key, str) or not key.strip():
            return NodeResult.failure("config key 'input_key' must be a non-empty string")
        values = context.workflow_inputs.get(key)
        if not isinstance(values, list):
            return NodeResult.failure(f"payload key {key!r} must be a list")
        if not all(isinstance(v, (int, float)) and not isinstance(v, bool) for v in values):
            return NodeResult.failure("payload list must contain only numbers")
        return NodeResult.success({"total": sum(values)})
```

Notes on conventions:

- **Validate config and inputs; return `NodeResult.failure(...)`** instead of
  raising. A returned failure is a clean, retryable node error; an exception is
  also caught by the engine and turned into a `runtime` error, but an explicit
  failure gives a stable message.
- **Fail fast on bad input** rather than coercing silently — typos surface as
  failures, not surprising output.
- **Keep the node pure.** Statelessness lets the engine retry attempts safely
  and run nodes concurrently.

## Registering the node

> A package that publishes only `flowforge.nodes` is the *simple* path: fine
> for built-in and small in-tree nodes, but it gets no manifest validation, no
> lifecycle, and no isolation. A real integration should also publish a
> `flowforge.capabilities` manifest — see **`docs/plugins.md`** and
> `examples/reference_plugin`.

The core discovers node plugins through the `flowforge.nodes` entry-point group.
The entry-point value is a dotted path to the node *class*. In your plugin's
`pyproject.toml`:

```toml
[project]
name = "flowos-node-acme"
version = "0.1.0"
requires-python = ">=3.13"
dependencies = ["flowforge-sdk"]

[project.entry-points."flowforge.nodes"]
sum = "acme_nodes.sum:SumNode"
```

Install the plugin into the backend environment (`uv pip install -e .` in the
plugin directory, or add it to the workspace) and it appears in `GET /nodes`
and becomes runnable in workflows with `node_type: "acme.sum"`.

## The bundled core nodes

The default deployment ships the following plugins, each a plain SDK node
registered through the same `flowforge.nodes` entry points. They double as
reference implementations for plugin authors.

| node_type           | Purpose                                                                                            |
| ------------------- | -------------------------------------------------------------------------------------------------- |
| `core.noop`         | Passes inputs through unchanged (reference implementation).                                        |
| `core.constant`     | Emits a fixed configured value; mapping values are spread into outputs, anything else under `value`. |
| `core.delay`        | Sleeps `seconds`, then passes merged inputs through unchanged.                                      |
| `core.http.request` | Performs an HTTP request (method, url, headers, body, timeout); refuses private/loopback targets (SSRF guard). |
| `core.template`     | Renders a string with `$name` / `$path.to.value` substitutions against merged inputs + payload.     |
| `core.condition`    | Evaluates an expression with the same engine as conditional edges; emits `result` (bool) and `value`. |
| `core.fail`         | Always fails with a configured `message`.                                                          |
| `core.wait`         | Pauses the run until a caller posts a decision to `POST /executions/{id}/resume`.                  |
| `core.set`          | Assembles a mapping of configured `fields`, each string value rendered with `core.template`'s `$name`/`$path.to.value` syntax against merged inputs; optionally layered over them (`keep_inputs`, default true). |
| `core.email.smtp`   | Sends an email over SMTP (STARTTLS by default); authenticated by a stored `basic` credential. Refuses private/loopback hosts (SSRF guard). |

`core.http.request` also accepts a `config["credential"]` reference naming a
stored `api_key`, `bearer`, `basic`, or `oauth2_client_credentials` credential;
whichever type the stored credential is builds the request's authentication
header (an `api_key` uses a configurable header, default `X-API-Key`; the
others set `Authorization`). No `credential` configured behaves exactly as
before.

### Input conventions

The engine delivers `context.inputs` keyed by **source node id** (e.g.
`{"n1": {"amount": 42}}`). Most core nodes want flat field access, so they use
the shared `merge_inputs` helper, which:

1. merges mapping outputs by key,
2. exposes non-mapping outputs under their source node id,
3. merges the workflow payload last (payload wins on conflicts).

Downstream nodes can then reference fields by name (`$amount`,
`input.amount`) regardless of how many upstream nodes feed them.

## SDK test suite

The SDK ships tests in `sdk/tests` covering the node primitives. Run them with:

```bash
uv run --package flowforge-sdk pytest -q
```

A full plugin walk-through is in `examples/reference_plugin`.
