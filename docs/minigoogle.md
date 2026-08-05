# MiniGoogle integration

[MiniGoogle](https://github.com/Yasser-Ameur-Dev/distributed-search-engine) is a
from-scratch distributed search engine written in Java 21: crawler, BM25 +
PageRank ranking, query planner, semantic reranking, and REST API. FlowOS talks
to it over that REST API through four workflow nodes.

The MiniGoogle source lives in this repository as a **git submodule** at
`services/minigoogle` (pinned to a commit), so the Docker stack can build it.

## Architecture

```
┌────────────┐   REST (http://minigoogle:8080)   ┌──────────────┐
│  MiniGoogle │ ◄──────────────────────────────── │  FlowOS API  │
│  (Java 21)  │   /api/v1/search, /suggest,      │   (Python)   │
│  standalone │   /stats, /crawl                  │              │
└────────────┘                                    └──────┬───────┘
                                                         │ invokes
                                                    ┌─────▼─────┐
                                                    │  workflow │
                                                    │   nodes   │
                                                    └───────────┘
```

FlowOS never embeds MiniGoogle: nodes issue HTTP calls to its REST API at run
time. Unlike `core.http.request`, these nodes are **not** SSRF-guarded, because
the target is operator-configured rather than attacker-supplied — but the
`base_url` scheme is still validated to `http`/`https`.

## Getting the submodule

Fresh clones need the submodule initialized:

```bash
git clone --recurse-submodules https://github.com/Yasser-Ameur-Dev/flow-os.git
# or, for an existing clone:
git submodule update --init --recursive
```

## Running MiniGoogle

### With Docker Compose (recommended)

`docker compose up` now starts MiniGoogle (standalone, port `8080`) alongside
Postgres, Redis, and the API. The API container is configured with
`MINIGOOGLE_URL=http://minigoogle:8080`, so the plugin nodes target the
container by default:

```bash
docker compose up --build
curl http://localhost:8080/api/v1/health   # {"status":"ok"}
```

### Running MiniGoogle as a local process

```bash
cd services/minigoogle
./gradlew build -x test
java -jar build/libs/mini-google.jar        # serves http://127.0.0.1:8080
```

Or point FlowOS at any reachable MiniGoogle instance by setting the
`MINIGOOGLE_URL` environment variable on the backend, or by configuring
`base_url` per node.

## Installing the plugin

`flowos-minigoogle-nodes` is a uv workspace member, so it is installed
automatically by `uv sync` (and inside the Docker image). In a running
development environment:

```bash
uv sync --all-packages
# restart the backend so the entry-point registry picks up the new nodes
```

After a restart, `GET /nodes` lists the four `mini.google.*` node types and
they appear in the editor palette.

## Node reference

The base URL for every node resolves in this order: the node's `base_url`
config → the `MINIGOOGLE_URL` environment variable → `http://127.0.0.1:8080`.

### `mini.google.search`

Searches the index.

| Config | Type | Default | Description |
|--------|------|---------|-------------|
| `query` | string | — | Search query (supports `{{ workflow.key }}` interpolation). |
| `base_url` | string | env/default | MiniGoogle base URL. |
| `page` | integer | `1` | Page number. |
| `page_size` | integer | `10` | Results per page. |

Outputs: `results` (list of `{url, title, snippet, score, bm25Score,
pageRankScore}`), `total_results`, `execution_time_ms`, `did_you_mean`.

### `mini.google.suggest`

Returns autocomplete suggestions for a prefix.

| Config | Type | Default | Description |
|--------|------|---------|-------------|
| `q` | string | — | Prefix to complete. |
| `base_url` | string | env/default | MiniGoogle base URL. |

Outputs: `suggestions` (list of strings).

### `mini.google.stats`

Returns index statistics.

| Config | Type | Default | Description |
|--------|------|---------|-------------|
| `base_url` | string | env/default | MiniGoogle base URL. |

Outputs: `document_count`, `vocabulary_size`, `average_document_length`,
`version`.

### `mini.google.crawl`

Crawls a URL and adds it to the index (triggers a reindex).

| Config | Type | Default | Description |
|--------|------|---------|-------------|
| `url` | string | — | URL to crawl and index. |
| `base_url` | string | env/default | MiniGoogle base URL. |

Outputs: `title`, `url`. The node fails when MiniGoogle reports
`"success": false`.

## Failure behavior

All nodes return `NodeResult.failure` when:

- a required config key is missing or malformed;
- MiniGoogle is unreachable or times out (10 s);
- MiniGoogle answers with a non-2xx status;
- the response does not match the expected shape.

Failures participate in the normal engine retry/timeout policy.

## Sample workflow

`examples/workflows/minigoogle_search.json` runs a search and summarizes the
outcome:

```
seed (constant {query}) ──→ search ({{ inputs.n1.query }}) ──→ summary (template)
                                          │                        ↓
                                          │             has results (condition)
                                          │                    ↙        ↘
                                          └────────────────→ no results    done
                                                            (fail)      (noop)
```

Run it without a payload; the constant supplies the query. The search node
interpolates `{{ inputs.n1.query }}` from the constant's output, the template
references the flattened `$query` / `$total_results` / `$execution_time_ms`,
and the condition branches on `input.total_results > 0` (fed both the search
output and the rendered summary).

## Testing

```bash
uv run --package flowforge pytest examples/minigoogle_nodes/tests -q
```

The suite drives every node through `httpx.MockTransport`, so no MiniGoogle
instance is required.

## Known limitations

- MiniGoogle's API has **no authentication**; it is intended for trusted
  networks. Do not expose it to the public internet.
- **Windows caveat:** MiniGoogle's crawl endpoint currently mis-serializes
  Windows paths (unescaped backslashes in the error payload) and cannot rewrite
  its memory-mapped demo index, so `mini.google.crawl` reports a clear failure
  when run against a Windows-native instance. Crawl works on Linux (for
  example, the Docker image). Search, suggest, and stats are unaffected.
- The Docker stack runs a single **standalone** node. MiniGoogle's multi-node
  cluster mode (coordinator + search nodes) is documented in its own
  `QuickStart.md` and can be targeted by pointing `base_url` at the
  coordinator.
- The backend must be restarted after installing the plugin so the
  entry-point registry discovers the new node types.
- `docker compose` is not exercised in CI; the MiniGoogle service is verified
  manually.
