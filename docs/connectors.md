# Connectors: declarative integration nodes

A connector is a JSON file that describes an integration entirely as data — a
base URL, an auth scheme, and a set of named operations (HTTP method, path,
request templates, and how to extract a result from the response) — with no
Python code of its own. This is FlowOS's equivalent of n8n's [declarative-style
node](https://docs.n8n.io/integrations/creating-nodes/build/declarative-style-node/).

Connector definitions live in `backend/src/flowforge/connectors/*.json` and are
loaded by `flowforge.infrastructure.connectors` at import time.

## File format

```json
{
  "id": "slack",
  "display_name": "Slack",
  "base_url": "https://slack.com/api",
  "auth": {"type": "bearer"},
  "docs_url": "https://api.slack.com/methods",
  "host_allowlist": ["discord.com"],
  "operations": {
    "send_message": {
      "display_name": "Send Message",
      "description": "Post a message to a Slack channel.",
      "method": "POST",
      "path": "/chat.postMessage",
      "effect": "unsafe",
      "config_schema": {
        "type": "object",
        "properties": {
          "channel": {"type": "string", "title": "Channel", "description": "..."},
          "text": {"type": "string", "title": "Text", "description": "..."}
        },
        "required": ["channel", "text"]
      },
      "request": {
        "query": {},
        "json": {"channel": "$config.channel", "text": "$config.text"},
        "headers": {}
      },
      "output": {"path": "/ok"}
    }
  }
}
```

* `auth.type` is one of `api_key`, `bearer`, `basic`, `oauth2_client_credentials`,
  `oauth2_authorization_code`, or `none`. `auth.header` names the header an
  `api_key` credential is sent under (defaults to `X-API-Key`; GitLab uses
  `PRIVATE-TOKEN`).
* `host_allowlist` is an optional top-level list of hostnames. When present,
  the final resolved URL's host must equal or be a subdomain of one of them,
  *in addition to* the SSRF guard (which only blocks private/loopback/
  link-local ranges, not arbitrary public hosts). Discord's webhook operation
  is the one shipped connector that needs this, since its endpoint is
  attacker-controlled config (`webhook_url`), not a fixed `base_url`.
* Every operation's `effect` is `unsafe`, `read_only`, or `idempotent` (see
  [failure-semantics.md](failure-semantics.md)); no shipped operation uses
  `idempotent`, because none of the target APIs are told about FlowOS's
  idempotency key.
* `config_schema` must be a JSON-schema object with a `properties` map; every
  property needs `title` and `description` so the editor can render a form.
  The loader adds a `credential` property automatically when `auth.type` is
  not `none`.
* `output.path` is a simple `/a/b/0`-style pointer into the parsed JSON
  response body. When set, the extracted value is returned under the node's
  `result` output key alongside the full response under `body`.

## Templating

`request.query`, `request.json`, and `request.headers`, plus `path` itself,
use the same `$name` / `$path.to.value` syntax as `core.template` and
`core.set` (see [engine.md](engine.md)). The scope resolved against is:

* the operation's own config fields, by name, at the top level (e.g. `$channel`);
* merged upstream node outputs and the workflow payload (config wins on
  conflict);
* a `$config.<field>` alias namespace, so a template can always be explicit
  about referencing config rather than upstream data;
* for connectors with `auth.type != "none"`, a `$credential.*` alias exposing
  the resolved credential payload — `$credential.value` for `api_key`/`bearer`,
  `$credential.username`/`$credential.password` for `basic`. This exists only
  because Telegram's Bot API embeds the token directly in the URL path
  (`/bot<token>/sendMessage`); there is no way to authenticate that call with a
  header instead, so `telegram.send_message`'s `path` is
  `/bot$credential.value/sendMessage`.

Unlike `core.template` (which always stringifies), a `request.json`/`query`
field whose value is *exactly* one `$path` placeholder (the whole string,
nothing else) resolves to the native JSON type at that path — so
`"$config.amount"` yields a number, not the text `"42"`. Any other string
(with the placeholder embedded in surrounding text) falls back to the usual
string interpolation. `path` itself is always rendered as a plain string,
since a URL path is always text regardless of the underlying value's type.

A `query`/`json`/`headers` key whose template references a variable that
is not present (e.g. an optional config field the workflow author left blank)
is silently **omitted** from the outgoing request rather than failing the
whole operation — this is what lets Slack's `conversations_list` accept
`limit`/`cursor` as optional. `path` has no such leniency: a missing path
segment fails the node, since the request cannot be routed at all without it.

## Adding a connector

Dropping a new `*.json` file into `backend/src/flowforge/connectors/` is
enough for the file itself to be picked up, validated, and turned into node
classes at import time — no other code changes. **However**, each generated
node class still needs one line added to `backend/pyproject.toml`'s
`[project.entry-points."flowforge.nodes"]` table, because the discovery
mechanism (`flowforge.infrastructure.registry.EntryPointNodeRegistry`) resolves
node types strictly from `importlib.metadata` entry points whose value is a
dotted `module:AttributeName` path — it has no notion of "one entry point that
expands into many node types" without a registry change, which is out of
scope here. So "drop a file, no code" is true for the connector definition
itself, but *not* fully code-free end to end: a new connector's operations
still need matching `pyproject.toml` entry-point lines, one per
`(connector, operation)` pair, each pointing at
`flowforge.infrastructure.connectors:<ConnectorId>_<operation_id>` (e.g.
`flowforge.infrastructure.connectors:Slack_send_message`).

## Shipped connectors

| Connector | Operation | Method | Effect | Auth |
|---|---|---|---|---|
| Slack | `send_message` | POST `/chat.postMessage` | unsafe | bearer |
| Slack | `conversations_list` | GET `/conversations.list` | read_only | bearer |
| Discord | `execute_webhook` | POST (full URL from `config.webhook_url`) | unsafe | none (host-allowlisted to `discord.com`) |
| Telegram | `send_message` | POST `/bot<token>/sendMessage` | unsafe | api_key (bot token, used in the path) |
| GitHub | `create_issue` | POST `/repos/{owner}/{repo}/issues` | unsafe | bearer |
| GitHub | `create_issue_comment` | POST `/repos/{owner}/{repo}/issues/{n}/comments` | unsafe | bearer |
| GitHub | `get_repository` | GET `/repos/{owner}/{repo}` | read_only | bearer |
| GitLab | `create_issue` | POST `/projects/{id}/issues` | unsafe | api_key (`PRIVATE-TOKEN` header) |
| SendGrid | `mail_send` | POST `/mail/send` | unsafe | bearer |
| Stripe | `retrieve_customer` | GET `/customers/{id}` | read_only | basic (API key as username, empty password) |
| Stripe | `create_customer` | POST `/customers` | unsafe | basic |

Note: Stripe's real API expects `create_customer`'s body as
`application/x-www-form-urlencoded`; this connector sends it as a JSON body
instead (`request.json`, the same mechanism every other connector uses) as a
deliberate simplification, called out here and in `connectors/stripe.json`
rather than silently diverging from the documented behavior.
