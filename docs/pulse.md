# Pulse integration

[Pulse](https://github.com/anomalyco/pulse) is a Go streaming broker exposed
exclusively over gRPC. FlowOS talks to it through four workflow nodes that
compile to `pulse.v1` calls against a running broker.

FlowOS never embeds Pulse: nodes issue gRPC calls at run time. The target
address is operator-configured (the `address` config key, `$PULSE_ADDR`, or
`127.0.0.1:9090`), so there is no attacker-controlled scheme to validate as
with HTTP.

## Architecture

```
┌──────────────┐  gRPC (pulse.v1)              ┌──────────────┐
│  Pulse broker │ ◄─────────────────────────── │  FlowOS API   │
│  (Go)         │  127.0.0.1:9090              │   (Python)    │
└──────────────┘                               └──────┬───────┘
                                                       │ invokes
                                                  ┌─────▼─────┐
                                                  │  workflow │
                                                  │   nodes   │
                                                  └───────────┘
```

## Running Pulse

Pulse is a Go project and requires a Go toolchain to build (it has no REST
gateway, so there is no container image or Python server to start):

```bash
cd /path/to/pulse
go run ./cmd/pulse        # listens on 127.0.0.1:9090 by default
```

Point the backend at it with the `PULSE_ADDR` environment variable, or set the
`address` config key per node. Phase 1 brokers accept a single partition
(partition `0`); create topics with `"partitions": 1`.

## Installing the plugin

`flowos-pulse-nodes` is a uv workspace member, so it is installed automatically
by `uv sync` (and inside the Docker image). In a running development
environment:

```bash
uv sync --all-packages
# restart the backend so the entry-point registry picks up the new nodes
```

After a restart, `GET /nodes` lists the four `pulse.*` node types and they
appear in the editor palette.

## Node reference

The address for every node resolves in this order: the node's `address` config
→ the `PULSE_ADDR` environment variable → `127.0.0.1:9090`.

### `pulse.broker_info`

Returns the broker's cluster identity and lifecycle state.

| Config | Type | Default | Description |
|--------|------|---------|-------------|
| `address` | string | env/default | Pulse gRPC address. |

Outputs: `cluster_id`, `broker_id`, `node_id`, `address`, `state`, `version`,
`started_at_ms`, `topics`.

### `pulse.create_topic`

Creates a topic on the broker.

| Config | Type | Default | Description |
|--------|------|---------|-------------|
| `name` | string | — | Topic name. |
| `partitions` | integer | `1` | Number of partitions (Phase 1 brokers accept `1`). |
| `config` | object | — | Optional: `max_message_bytes`, `retention_ms`, `retention_bytes`, `cleanup_policy`, `replication_factor`. |
| `address` | string | env/default | Pulse gRPC address. |

Outputs: `name`, `topic` (full topic object).

### `pulse.publish`

Publishes a batch of messages and returns the assigned offsets.

| Config | Type | Default | Description |
|--------|------|---------|-------------|
| `topic` | string | — | Topic to publish to. |
| `partition` | integer | `0` | Partition to publish to. |
| `messages` | object or array | — | One message object or a list. See message fields below. |
| `address` | string | env/default | Pulse gRPC address. |

Message fields: `payload` (string, object, or bytes), `key`, `event_id`,
`headers` (object of string values), `content_type`, `correlation_id`,
`trace_id`, `retry_count`, `ttl_ms`, `priority`, `schema_version`.

Outputs: `topic`, `partition`, `offsets` (list), `first_timestamp_ms`.

### `pulse.consume`

Consumes records from a topic — either a bounded replay of the log or a
live-follow up to a record/time budget. The node **never fails** when its time
budget elapses without new records: it returns whatever was collected, so
branch on `count` downstream.

| Config | Type | Default | Description |
|--------|------|---------|-------------|
| `topic` | string | — | Topic to consume from. |
| `partition` | integer | `0` | Partition to consume from. |
| `consumer` | string | — | Optional consumer name; resumes from its stored cursor. |
| `start_offset` | integer | — | Optional explicit offset to start from (overrides the cursor). |
| `follow` | boolean | `false` | Wait for new records (default: replay then stop). |
| `max_records` | integer | `100` | Maximum records to return. |
| `max_wait_seconds` | number | `5` | Maximum seconds to keep consuming. |
| `address` | string | env/default | Pulse gRPC address. |

Outputs: `records` (list of record objects with `topic`, `partition`, `offset`,
`timestamp_ms`, and a nested `message`), `count`.

## Failure behavior

All nodes return `NodeResult.failure` when:

- a required config key is missing or malformed;
- the broker is unreachable or a unary call times out (10 s);
- the broker answers with a gRPC error (the status code and detail are
  included).

Failures participate in the normal engine retry/timeout policy. `pulse.consume`
is the exception: an empty or timed-out read succeeds with `count == 0`.

## Sample workflow

`examples/workflows/pulse_publish_consume.json` creates a topic, publishes two
messages, consumes them back, and renders a summary:

```
payload (constant) ──► create topic ──► publish ──► consume ──► delivered (condition)
     │                                                    │          ↙        ↘
     └──────────────────────────────────────────────────► │      no records  done
                                                           │       (fail)    (noop)
                                                           └────► summary (template)
```

`examples/workflows/pulse_notifly_alert.json` chains Pulse with the NotiFly
plugin: it consumes an ingested event and raises a notification per event.
Pulse messages default their `trace_id`/`correlation_id` to the FlowOS
execution id, so the broker log stays correlated with the notification trail
produced downstream.

## Testing

```bash
uv run --package flowforge pytest examples/pulse_nodes/tests -q
```

The unit suite drives every node through an in-process `grpc.aio` server with
fake broker/pubsub servicers, exercising real protobuf serialization and the aio
transport without a Pulse binary. The environment-gated integration suite
(`test_pulse_integration.py`) skips unless a live broker answers on
`PULSE_ADDR`; it exercises `broker_info` and a create → publish → consume
round-trip.

## Known limitations

- Pulse is gRPC-only and requires a Go toolchain; the FlowOS CI does not build
  or run a Pulse broker, so the integration suite is environment-gated and
  verified manually.
- Phase 1 brokers accept a single partition (`0`); multi-partition topics are
  not exercised.
- The backend must be restarted after installing the plugin so the entry-point
  registry discovers the new node types.
- The generated `pulse.v1` protobuf stubs are vendored under
  `examples/pulse_nodes/src/pulse` and pinned to the proto contract at the time
  of generation; regenerate them when the Pulse protos change.
