# FlowOS Runtime Architecture Audit

> **HISTORICAL DOCUMENT — superseded.**
>
> This audit records the state of the runtime on **2026-08-08**. Its central
> finding — that the capability/plugin subsystem was implemented but dead at
> runtime — **is no longer true**. The capability subsystem is now the single
> execution authority: plugins are discovered, validated, isolated, started,
> and bound at startup, and `GET /nodes`, the scheduler, and the executor all
> resolve through `CapabilityRegistry`.
>
> Read **`docs/plugins.md`** for the current architecture. This file is kept
> only as a record of what was wrong and why the current design exists.

---

**Date:** 2026-08-08
**Scope:** Read-only, code-level audit of the node registry, plugin system,
capability system, lifecycle, hosts, RPC/protocol, SDK, executor wiring,
composition root, frontend discovery, and MiniGoogle integration.
**Result:** The node ecosystem is the only architecture that runs in
production. The entire capability/plugin subsystem is implemented,
unit-tested, and dead at runtime.

---

## 1. Executive summary

FlowOS ships **two parallel plugin ecosystems** that share a naming scheme but
are not connected:

1. **Node ecosystem (authoritative at runtime).**
   `flowforge.nodes` entry points → SDK `BaseNode` classes → 
   `EntryPointNodeRegistry` → `WorkflowExecutor`. Fully wired in the
   composition root and exercised end-to-end by the workflow engine, the
   `GET /nodes` API, and the frontend palette.
2. **Capability ecosystem (dead code).** `flowforge.capabilities` entry
   points → `CapabilityManifest` → `CapabilityRegistry`, 
   `PluginLifecycleService`, `InProcessPluginHost`/`ProcessPluginHost`, and
   the full JSON-RPC protocol (`RpcClient`/`RpcServer`/`MessageTransport`).
   Zero production call sites; instantiated only in tests.

The live execution path is:

```
main.py:173  EntryPointNodeRegistry()                 (flowforge.nodes group)
main.py:204  └─> Scheduler(queue, provider, registry, executions, bus)
scheduler.py:169  └─> WorkflowExecutor(plan, registry, bus)
executor.py:441     └─> runner = registry.get(node_type)
executor.py:463        └─> await runner.run(NodeContext) → NodeResult
```

Nothing in `presentation/main.py`, the executor, or the frontend references a
capability, a plugin host, or the RPC protocol.

---

## 2. The authoritative runtime architecture (live path)

### 2.1 Composition root — `backend/src/flowforge/presentation/main.py`

`create_app()` constructs exactly one registry and wires it everywhere:

- `main.py:173` — `node_registry = registry or EntryPointNodeRegistry()`
- `main.py:201-207` — injected into `Scheduler(queue, provider, registry,
  executions, bus)`
- `main.py:237` — stored on `app.state.registry`; surfaced by
  `dependencies.py:51-53` (`get_node_registry`) to the `/nodes` routes.
- The executor is **not** constructed here — it is built per job inside
  `Scheduler._run_job` (`scheduler.py:169`).

The capability/plugin subsystem is **absent**: no `PluginLifecycleService`,
no `CapabilityRegistry`, no plugin host, no `flowforge.capabilities`
discovery, no RPC, no secret/credential provider port wiring.

### 2.2 Registry — `backend/src/flowforge/infrastructure/registry.py`

- `_ENTRY_POINT_GROUP = "flowforge.nodes"` (line 19).
- Lazy discovery on first use (`_ensure_loaded`, lines 62-74): scans
  `entry_points().select(group=...)`, loads each class, requires a
  `NodeManifest` class attribute, keys runners by `manifest.node_type`,
  instantiates **one instance per type, no arguments**, caches for the
  process lifetime, and raises `ValueError` on duplicate node types.
- API: `get(node_type) -> NodeRunner`, `__contains__`, `list() -> sorted
  manifests`. Satisfies the `NodeRegistry` port structurally
  (`ports.py:70-91`: `get`/`__contains__`/`list`).
- Unknown node type → `KeyError` → executor converts to a clean
  `ErrorKind.CONFIGURATION` failure (`executor.py:383-392`).

### 2.3 SDK — `sdk/src/flowforge_sdk/node.py`

- `BaseNode` (ABC): `manifest: ClassVar[NodeManifest]` enforced by
  `__init_subclass__` (line 144-148); abstract `async run(NodeContext) ->
  NodeResult`. `node_type` lives only in `NodeManifest.node_type`.
- `NodeManifest` (lines 28-64): `node_type`, `display_name`, `description`,
  `category`, `icon`, `version`, `input_keys`, `output_keys`,
  `config_schema`. Frozen, slots, validated.
- `NodeContext` (lines 97-131): `workflow_id`, `execution_id`, `node_id`,
  `node_name`, `attempt`, `config`, `inputs`, `workflow_inputs`.
- `NodeResult` (lines 67-94): `outputs` (MappingProxy), `error`;
  `success()/failure()` factories; `succeeded` property.
- `NodeOutcome` (lines 21-25): exported, unit-tested, **unused in the
  runtime path** — dead surface.

### 2.4 Executor wiring — `backend/src/flowforge/application/executor.py`

- Constructor takes `plan`, `registry: NodeRegistry`, `bus` (line 86-92).
- The single lookup site is `_invoke` at **line 441**:
  `runner = self._registry.get(compiled.node_type)`.
- Builds a `NodeContext` with interpolated config (lines 442-462) and calls
  `await runner.run(context)` (line 463).
- Supports `resume_from` (lines 100-134). **Resolved after the audit:** the
  scheduler now passes it and a `CheckpointStore` is wired — see Step 6.

### 2.5 Bundled core nodes — `backend/src/flowforge/infrastructure/nodes/`

Seven plain `flowforge.nodes` entry points declared in
`backend/pyproject.toml:29-36` (`core.noop`, `core.constant`, `core.delay`,
`core.http.request`, `core.template`, `core.condition`, `core.fail`). **Not
hardcoded** in the registry — they load through the same entry-point path as
any third-party plugin. `nodes/__init__.py` is a re-export convenience
module the registry never imports.

### 2.6 Entry points across the repo — the only group that exists

| File | Group | Entries |
|---|---|---|
| `backend/pyproject.toml:29-36` | `flowforge.nodes` | 7 core nodes |
| `examples/minigoogle_nodes/pyproject.toml:15-19` | `flowforge.nodes` | `search`, `suggest`, `stats`, `crawl` |
| `examples/reference_plugin/pyproject.toml:12-14` | `flowforge.nodes` | `sum`, `uppercase` |
| `sdk`, `contracts`, root `pyproject.toml` | — | none |

**No `flowforge.capabilities` entry point is declared by any package in the
repo**, even though `discovery.py:27` and `CHANGELOG.md:298` reference the
group.

### 2.7 MiniGoogle integration (the shipping example)

`flowos_minigoogle_nodes/nodes.py` — `SearchNode`, `SuggestNode`,
`StatsNode`, `CrawlNode` — is a textbook node-ecosystem plugin: subclasses
`BaseNode`, class-attr `NodeManifest`, stateless `async run`, optional
`httpx` transport injection for tests. Uses only `flowforge.nodes`. No
`CapabilityManifest`, no lifecycle, no protocol.

### 2.8 Frontend discovery

- `GET /nodes` (`presentation/api/nodes.py:17-37`, gated on
  `system.read`) → `frontend/src/api/client.ts:192` `listNodes()`.
- Consumed by the editor palette (`WorkflowEditorPage.tsx:87-90,333`) and
  the Settings node-registry table (`SettingsPage.tsx:287,307-345`).
- The node config panel is a raw Monaco JSON editor and **does not consume**
  `config_schema`/`input_keys`/`output_keys`.
- **Zero** `capabilit*` matches in any frontend `.ts`/`.tsx` file.

---

## 3. Implemented but unused (dead code at runtime)

Every component below is built, typed, and covered by unit tests but has no
production call site. The only consumer relationships are test files.

| Component | Definition | Production call sites |
|---|---|---|
| `CapabilityManifest`, `NodeContract`, `CredentialRequirement`, `RuntimeKind` | `contracts/src/flowforge_contracts/capability.py` | none (no `presentation/` import) |
| `flowforge_contracts.protocol` types (all 25) | `contracts/src/flowforge_contracts/protocol.py` | none in `presentation/`; only dead plugin subsystem |
| `flowforge_contracts` events/artifact/wire | `events.py`, `artifact.py`, `_wire.py` | none at runtime |
| `CapabilityIdentity` | `backend/src/flowforge/domain/capability.py:26` | only via test-only `PluginLifecycleService` |
| `PluginState`, `PluginStatus`, transition table | `backend/src/flowforge/domain/plugin.py` | only via test-only `PluginLifecycleService` |
| `PluginLifecycleService` | `backend/src/flowforge/application/lifecycle.py:46` | none (constructed only in `test_lifecycle.py:79,98`) |
| `manifest_to_identity`, `validate_manifest` | `backend/src/flowforge/application/contracts.py` | only via lifecycle (test-only) |
| `CapabilityRegistry`, `PluginBinding` | `backend/src/flowforge/infrastructure/plugins/registry.py:33` | none |
| `EntryPointPluginDiscovery` | `plugins/discovery.py:34` | none |
| `InProcessPluginHost` | `plugins/inprocess.py:36` | none (test-only) |
| `ProcessPluginHost`, `PluginSession` | `plugins/process_host.py:79/38` | none (test-only) |
| `RpcClient`, `RpcServer`, `RpcHandler`, `MessageTransport` | `infrastructure/protocol/*` | none in runtime; only dead hosts |
| `CapabilityExecutor` port | `application/ports.py:368-382` | **no implementation exists at all** |

Docstrings confirm the intended-but-unfinished state:

- `lifecycle.py:55` — "the infrastructure layer supplies concrete
  implementations in Phase 5D."
- `plugins/__init__.py:8` — "Nothing in the application or domain layers
  imports this package."

---

## 4. Duplication map

1. **Two node-type registries.** `EntryPointNodeRegistry`
   (`infrastructure/registry.py`, keyed node_type → runner, lazy, wired to
   executor) and `CapabilityRegistry` (`plugins/registry.py`, keyed node_type
   → `PluginBinding` holding a host, eager `bind()`, unwired). Same
   node-type-uniqueness concept, enforced with two separate `ValueError`s
   (`registry.py:72` and `plugins/registry.py:55-58`). No shared code, no
   delegation, no imports between them.
2. **`CapabilityManifest` vs `CapabilityIdentity`.** 10 overlapping fields;
   the translation bridge `application/contracts.py:manifest_to_identity`
   exists but is test-only.
3. **`NodeContract` vs `NodeManifest`.** `NodeContract`'s own docstring
   calls itself "a superset of the SDK's NodeManifest" but there is **no
   adapter or `to_mapping` on `NodeManifest`** — a conversion gap, not yet
   wired.
4. **Raw-dict envelopes vs typed envelopes.** `RpcClient.request` builds raw
   dicts (`client.py:147-151`); `RpcServer` reads/writes raw dicts
   (`server.py:98-132`); the typed `JsonRpcRequest/Response/Notification`
   dataclasses (`contracts/protocol.py:587-727`) are used only by their own
   tests.
5. **Two run-state vocabularies.** `ExecutionStatus`
   (`contracts/protocol.py:131`) vs `PluginStatus` (`domain/plugin.py:27`) —
   parallel `running/completed/cancelled/failed` and
   `READY/RUNNING/STOPPED/FAILED` with no mapping layer.
6. **Unreferenced protocol types.** `CapabilityDescriptor`, `CancelRequest`,
   `CancelResult`, `ValidateRequest/Result`, `ErrorResponse`,
   `ProtocolErrorCode`, `Heartbeat` dataclass, `NodeOutcome`, and the
   `Heartbeat` type vs `RpcClient.heartbeat()` (which sends a raw dict).

---

## 5. Inconsistencies and latent defects

1. **`flowforge_sdk.plugin` does not exist.** `ProcessPluginHost`'s default
   spawn command is `(sys.executable, "-m", "flowforge_sdk.plugin")`
   (`process_host.py:104-108`), but the SDK ships only `__init__.py` and
   `node.py`. Any default-configured `ProcessPluginHost.start()` fails with
   `ModuleNotFoundError`. The only test touching the default asserts the
   string; the real subprocess path (`_spawn_process`,
   `process_host.py:167-186`) is never executed.
2. **`flowforge.capabilities` is declared but unregistered.** Referenced in
   code (`discovery.py:27`), ports (`ports.py:311`), and CHANGELOG
   (`CHANGELOG.md:298`), but no `pyproject.toml` in the repo declares it and
   neither example plugin produces a `CapabilityManifest`.
3. **`NodeManifest` instantiation vs. instance reuse.** SDK docstring says
   node instances are "short-lived" (fresh per attempt), but
   `EntryPointNodeRegistry` caches one instance per type for the process
   lifetime (`registry.py:73`). Stateless nodes are fine; stateful nodes
   would not be.
4. **`resume_from` is unreachable.** The executor implements and tests
   resume (4 tests, `test_executor.py:522-650`), but the scheduler never
   passes `resume_from` (`scheduler.py:170`) and no checkpoint store is
   wired in `main.py` — consistent with ROADMAP's "durable checkpoints:
   planned". **Resolved by Step 6 below.**
5. **Stale reference.** `contracts/__init__.py:11` and `protocol.py:6` point
   at a `flowforge_contracts.schemas` module that does not exist.
6. **CI gap.** CI runs ruff/mypy/pytest on backend/sdk/contracts/minigoogle
   but not the frontend build/lint, and the reference plugin is outside the
   uv workspace (setuptools, untested, untyped).
7. **`CapabilityExecutor` port has no implementation** (`ports.py:368`), so
   even the capability model's own execution port is unsatisfied.

---

## 6. Determination: which architecture is authoritative

**The node ecosystem is the sole authoritative runtime architecture.** It is
the only one wired in the composition root, exercised by the executor, served
by the `/nodes` API, and consumed by the frontend. The capability ecosystem
is a Phase 5D prototype — internally coherent, fully unit-tested, but
unreachable: no manifest producer, no lifecycle wiring, no executor adapter,
no RPC listener, and no process-entry module.

The SDK (`flowforge_sdk`) is the effective public plugin contract; the
`flowforge_contracts` package and the capability/protocol layers are
currently an unused superset of it.

---

## 7. Migration path to a unified capability/plugin runtime

Goal: one runtime in which a plugin declares a `CapabilityManifest`
(describing nodes + lifecycle + runtime kind) that can execute either
in-process or out-of-process, while preserving the working node path and the
public `flowforge.nodes` contract. **Smallest safe sequence — each step
independently shippable and green:**

### Step 0 — make the current path bulletproof (no behavior change)

- Fix `ProcessPluginHost` default command (`flowforge_sdk.plugin` → a module
  that exists) or drop the default and require an explicit command.
- Add a real subprocess integration test for `ProcessPluginHost` using a
  tiny stdio entry module, or remove the untested spawn path.
- Document (or fix) the "fresh instance per attempt" vs. registry singleton
  mismatch in the SDK docstring.
- Correct the stale `flowforge_contracts.schemas` references.

### Step 1 — close the manifest gap (pure additions)

- Add `NodeManifest.to_mapping()`/`from_mapping()` to the SDK and a
  `NodeContract.from_manifest()` adapter in contracts so a capability
  manifest can embed the existing node manifests (kills duplication §4.3).
- Optionally add `sdk` entry-point aliases: a `flowforge.capabilities`
  entry point value pointing at a class that returns a
  `CapabilityManifest`, so plugins can declare capabilities without new
  machinery.

### Step 2 — unify the registries (executor-facing)

- Make `CapabilityRegistry` satisfy the `NodeRegistry` port: add
  `get`/`__contains__`/`list` backed by its `_by_node_type` bindings, and
  let `bind()` accept either an SDK runner or a host+runtime-kind. This is
  the single biggest simplification — the executor keeps calling
  `registry.get(node_type)` and the registry decides in-process vs.
  out-of-process.
- Implement `CapabilityExecutor` as a thin adapter over `CapabilityRegistry`
  (`host_for(node_type).execute(...)`), deleting the unsatisfied port.

### Step 3 — wire lifecycle into the composition root

- Construct `EntryPointPluginDiscovery` + `PluginLifecycleService` +
  `InProcessPluginHost` (and, opt-in, `ProcessPluginHost`) in
  `create_app()`.
- On lifespan startup: `discover()` → `initialize()`/`start_plugin()` →
  `CapabilityRegistry.bind()`. On shutdown: `shutdown_all()`.
- Register in-process-capable plugins that also declare node types with the
  same `EntryPointNodeRegistry` so existing workflows keep running
  untouched.

### Step 4 — route the executor through the unified registry

- Swap `main.py:173` from `EntryPointNodeRegistry()` to a
  `CapabilityRegistry` that lazily seeds itself from `flowforge.nodes` (so
  `core.*` and example plugins still resolve). The executor path
  (`executor.py:441`) is unchanged by design.
- Keep `GET /nodes` reading from the same unified registry (it already maps
  manifests via `_read`).

### Step 5 — reactivate the RPC path (out-of-process)

- Add the missing `flowforge_sdk.plugin` process entry module implementing
  `RpcHandler` (`initialize`/`execute`/`cancel`/`heartbeat`/`shutdown`) over
  stdio via `MessageTransport` + `RpcServer`.
- Have `ProcessPluginHost` handshake and dispatch through it; gate on
  `CapabilityManifest.supported_runtime == PROCESS`.
- Add end-to-end tests: real subprocess → `RpcClient` → `RpcServer` →
  `BaseNode.run`.

### Step 6 — checkpoint/resume wiring (orthogonal, unblocks durability) ✅ implemented

- ✅ Wire a `CheckpointStore` port (in-memory now, SQL/Redis later) into the
  scheduler and pass `resume_from` into `WorkflowExecutor.execute`
  (`scheduler.py:170`); surface resume through the run API. Independent of
  the plugin unification and safe to schedule separately.
  - `CheckpointStore` protocol (`ports.py`) with SQL
    (`SqlCheckpointStore`, `executions.checkpoint` JSON column, migration
    `c3b57f05cad4`) and in-memory adapters, wired in `main.py`.
  - The scheduler persists a versioned `ExecutionState` frontier after every
    batch that completes without failure and passes `resume_from` into
    `WorkflowExecutor.execute`.
  - `POST /workflows/{workflow_id}/runs` accepts `resume_from`; a checkpoint
    whose `workflow_version` mismatches the stored workflow is refused as a
    configuration error.

### Step 7 — frontend + docs + CI

- Surface `config_schema`/`input_keys`/`output_keys` (and capability
  metadata) in the node config panel so schema-driven editing exists.
- Update `docs/*` and CHANGELOG to describe the unified runtime; remove the
  stale `schemas` references.
- Add frontend build/lint to CI and bring the reference plugin into the
  workspace.

### Ordering rationale

- Steps 0-2 require **no executor or composition-root change** and are
  independently green; Step 3-4 flip the executor onto the unified registry
  while keeping the node path byte-identical.
- Step 5 is the only true new-runtime work and is fully test-isolated.
- Steps 6-7 are orthogonal and can be parallelized.

---

## 8. What to keep vs. remove (guidance, not yet a decision)

- **Keep and elevate:** `EntryPointNodeRegistry` semantics, SDK
  `BaseNode`/`NodeManifest`/`NodeContext`/`NodeResult`, `WorkflowExecutor`
  lookup contract, `flowforge.nodes` entry-point group, `NodeRegistry` port.
- **Keep as the superset layer:** `CapabilityManifest`/`NodeContract`/
  `CapabilityIdentity` once a manifest→node adapter exists; the lifecycle
  state machine; `InProcessPluginHost` (already bridges registry → SDK);
  `MessageTransport` + `RpcServer` (transport is sound and tested).
- **Remove or gate behind tests:** the `flowforge_sdk.plugin` default
  command; typed envelope dataclasses if the client/server keep using raw
  dicts; unreferenced protocol types (`CapabilityDescriptor`,
  `CancelRequest/Result`, `ValidateRequest/Result`, `Heartbeat`,
  `NodeOutcome`) unless Stage B features need them.
