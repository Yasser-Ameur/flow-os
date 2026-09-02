"""The ``core.wait`` node: pauses the run for an external decision.

This is FlowOS's equivalent of n8n's Wait node or Windmill's approval step.
Unlike other core nodes it does not compute an output on its first run: it
suspends the execution instead. The executor records the node as ``waiting``,
checkpoints the run, and the execution transitions to ``paused``. The run
continues in one of three ways:

* a caller posts a payload to ``POST /executions/{execution_id}/resume`` --
  the executor delivers that payload as this node's output directly, so
  ``run`` is never invoked again for the same decision. A human without a
  platform login can supply that payload through
  ``GET /executions/{execution_id}/resume``'s rendered form instead of
  crafting the request by hand -- n8n's Wait node calls this resume mode
  "form submitted" (see ``presentation.api.wait_forms``);
* ``timeout_seconds`` elapses with no resume, and
  ``WaitDeadlineSweeper`` (see
  :mod:`flowforge.application.wait_deadlines`) resolves it per
  ``on_timeout``: ``"continue"`` succeeds the node with an empty output,
  ``"fail"`` (the default) ends the run failed with
  ``ErrorKind.TIMEOUT`` on this node;
* ``POST /executions/{execution_id}/cancel`` cancels the paused run outright.

The deadline and the resume token a caller without a platform login can use
instead of a JWT are both computed by the scheduler at pause time, not by
this node -- see ``Scheduler._prepare_pause``.
"""

from __future__ import annotations

import re
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime

from flowforge_sdk import BaseNode, NodeContext, NodeEffect, NodeManifest, NodeResult

#: The field types the rendered resume form understands. Mirrors the plain
#: HTML inputs a browser can render without a script: n8n's own Wait node
#: form supports the same small set for the same reason.
FORM_FIELD_TYPES: frozenset[str] = frozenset({"text", "textarea", "number", "boolean", "select"})

#: A field ``key`` becomes both a JSON object key in the resume payload and an
#: HTML ``name``/``id`` attribute, so it is held to the same shape as any
#: other identifier in this codebase rather than to arbitrary JSON-string
#: rules.
_KEY_PATTERN = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")

#: n8n's Wait node offers four resume modes; FlowOS exposes the same four
#: without a new mechanism -- ``interval`` and ``at`` are just a deadline with
#: ``on_timeout: "continue"`` forced (see ``Scheduler._prepare_pause`` and
#: ``WaitDeadlineSweeper``).
WAIT_MODES: frozenset[str] = frozenset({"webhook", "form", "interval", "at"})


def validate_mode(config: Mapping[str, object]) -> str | None:
    """Return an error message if ``config``'s mode-dependent fields disagree, else ``None``.

    The manifest's ``config_schema`` only checks each field's own type, not
    the cross-field requirements a mode implies -- the same reason
    :func:`validate_form` exists below. Checked again here, at run time, so a
    workflow with a mismatched ``core.wait`` config fails the node outright
    instead of pausing behind a wait nothing can ever resolve as configured.
    """
    mode = config.get("mode", "webhook")
    if mode not in WAIT_MODES:
        return f"mode must be one of {sorted(WAIT_MODES)}"
    if mode == "interval":
        timeout_seconds = config.get("timeout_seconds")
        if not isinstance(timeout_seconds, (int, float)) or isinstance(timeout_seconds, bool):
            return "mode 'interval' requires timeout_seconds"
        if timeout_seconds <= 0:
            return "mode 'interval' requires a positive timeout_seconds"
    elif mode == "at":
        resume_at = config.get("resume_at")
        if not isinstance(resume_at, str) or resume_at == "":
            return "mode 'at' requires resume_at"
        try:
            parsed = datetime.fromisoformat(resume_at)
        except ValueError:
            return "resume_at must be an ISO 8601 datetime with an offset"
        if parsed.tzinfo is None:
            return "resume_at must include a UTC offset"
        if parsed <= datetime.now(UTC):
            return "resume_at must be in the future"
    return None


def validate_form(form: object) -> str | None:
    """Return an error message if ``form`` is not a well-formed wait form, else ``None``.

    Checks the two properties the manifest's ``config_schema`` cannot express
    on its own -- the schema validator (see
    ``flowforge.application.workflow_validation``) walks one value against
    one schema at a time, so it has no way to compare a field's key against
    its siblings for uniqueness. Both are checked again here, at run time, so
    a workflow whose ``core.wait`` config carries a broken form fails the node
    outright instead of pausing behind a form nobody can submit.
    """
    if form is None:
        return None
    if not isinstance(form, Mapping):
        return "form must be an object"
    fields = form.get("fields")
    if not isinstance(fields, Sequence) or isinstance(fields, (str, bytes)):
        return "form.fields must be an array"
    seen: set[str] = set()
    for index, item in enumerate(fields):
        if not isinstance(item, Mapping):
            return f"form.fields[{index}] must be an object"
        key = item.get("key")
        if not isinstance(key, str) or not _KEY_PATTERN.match(key):
            return f"form.fields[{index}].key must be an identifier"
        if key in seen:
            return f"form.fields[{index}].key {key!r} is not unique"
        seen.add(key)
        field_type = item.get("type")
        if field_type not in FORM_FIELD_TYPES:
            return f"form.fields[{index}].type must be one of {sorted(FORM_FIELD_TYPES)}"
    return None


class WaitNode(BaseNode):
    """Suspends the run until it is resumed with an external payload."""

    manifest = NodeManifest(
        node_type="core.wait",
        display_name="Wait",
        description=(
            "Pauses the run here until it is resumed, in one of four modes: "
            "'webhook' (POST /executions/{execution_id}/resume with a JSON "
            "payload), 'form' (a human fills in GET .../resume's rendered "
            "form), 'interval' (resumes on its own after timeout_seconds), "
            "or 'at' (resumes on its own at resume_at)."
        ),
        category="core",
        icon="wait",
        version="1.0.0",
        config_schema={
            "mode": {
                "type": "string",
                "enum": sorted(WAIT_MODES),
                "description": (
                    "'webhook' (default): resumed by a caller posting a payload. "
                    "'form': resumed by a human filling in the rendered form. "
                    "'interval': resumes on its own after timeout_seconds elapses. "
                    "'at': resumes on its own at resume_at."
                ),
                "default": "webhook",
            },
            "resume_at": {
                "type": ["string", "null"],
                "description": (
                    "Mode 'at' only: the ISO 8601 instant (with a UTC offset) this "
                    "wait resumes at. Must be in the future when the run pauses."
                ),
                "default": None,
            },
            "reason": {
                "type": "string",
                "description": "Optional note explaining what the run is waiting for.",
            },
            "timeout_seconds": {
                "type": ["number", "null"],
                "description": (
                    "Seconds to wait for a resume before the deadline sweeper acts on "
                    "on_timeout. null (the default) waits indefinitely. Required, and "
                    "must be positive, for mode 'interval'."
                ),
                "default": None,
            },
            "on_timeout": {
                "type": "string",
                "enum": ["fail", "continue"],
                "description": (
                    "What happens when timeout_seconds elapses with no resume: 'fail' "
                    "(default) ends the run failed with a timeout error on this node; "
                    "'continue' succeeds this node with an empty output."
                ),
                "default": "fail",
            },
            "form": {
                "type": ["object", "null"],
                "default": None,
                "description": (
                    "Optional form a human without a platform login fills in at "
                    "GET /executions/{execution_id}/resume to supply the resume "
                    "payload. null (the default) renders a bare Continue button "
                    "instead."
                ),
                "required": ["title", "fields"],
                "properties": {
                    "title": {"type": "string"},
                    "fields": {
                        "type": "array",
                        "items": {
                            "type": "object",
                            "required": ["key", "label", "type"],
                            "properties": {
                                "key": {
                                    "type": "string",
                                    "pattern": _KEY_PATTERN.pattern,
                                    "description": (
                                        "Identifier: becomes both the resume payload's "
                                        "key and the form field's name, and must be "
                                        "unique among the form's fields."
                                    ),
                                },
                                "label": {"type": "string"},
                                "type": {
                                    "type": "string",
                                    "enum": sorted(FORM_FIELD_TYPES),
                                },
                                "required": {"type": "boolean"},
                                "options": {
                                    "type": "array",
                                    "items": {"type": "string"},
                                    "description": "Choices for a 'select' field.",
                                },
                            },
                        },
                    },
                },
            },
        },
        effect=NodeEffect.PURE,
    )

    async def run(self, context: NodeContext) -> NodeResult:
        mode_error = validate_mode(context.config)
        if mode_error is not None:
            return NodeResult.failure(f"invalid wait config: {mode_error}")
        form_error = validate_form(context.config.get("form"))
        if form_error is not None:
            return NodeResult.failure(f"invalid form config: {form_error}")
        reason = context.config.get("reason")
        return NodeResult.suspend(reason=reason if isinstance(reason, str) else None)
