"""HTML rendering for the unauthenticated wait-resume form.

``GET /executions/{execution_id}/resume`` renders a self-contained page a
human without a platform login can open, fill in, and submit -- n8n's Wait
node calls this resume mode "form submitted". There is no templating engine
here on purpose: every value that reaches a page is workflow-author or
end-user content (a wait node's ``reason``, a form's ``title``/``label``s and
``options``, a submitted value), never code, so it is escaped with
``html.escape`` before it is concatenated into the markup.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from html import escape

_STYLE = """
:root{color-scheme:dark;--ink-0:#f4f7f6;--ink-1:#dce5e2;--ink-2:#aebbb7;--canvas:#080b0b;
--surface:#111615;--surface-2:#161c1a;--line:rgba(190,216,207,.14);
--line-strong:rgba(190,216,207,.22);--mint:#94f7c7;--mint-strong:#5ce9ad;--mint-ink:#062117;
--red:#ff8d91;}
*{box-sizing:border-box;}
html,body{margin:0;background:var(--canvas);color:var(--ink-1);}
body{min-height:100vh;display:flex;align-items:center;justify-content:center;padding:24px;
font-family:"Segoe UI",Manrope,Arial,sans-serif;}
.card{width:100%;max-width:480px;background:var(--surface);border:1px solid var(--line);
border-radius:14px;padding:28px 24px;box-shadow:0 24px 60px rgba(0,0,0,.32);}
h1{margin:0 0 6px;font-size:19px;color:var(--ink-0);}
.eyebrow{margin:0 0 18px;color:var(--mint-strong);font-size:11px;letter-spacing:.08em;
text-transform:uppercase;font-weight:700;}
.reason{margin:0 0 20px;padding:12px 14px;border:1px solid var(--line);border-radius:8px;
background:var(--surface-2);color:var(--ink-2);font-size:14px;white-space:pre-wrap;}
label{display:block;margin:16px 0 6px;font-size:13px;font-weight:600;color:var(--ink-1);}
input[type=text],input[type=number],textarea,select{width:100%;padding:10px 12px;
border:1px solid var(--line-strong);border-radius:8px;background:var(--surface-2);
color:var(--ink-0);font-size:14px;font-family:inherit;}
textarea{min-height:90px;resize:vertical;}
.checkbox-row{display:flex;align-items:center;gap:8px;margin:16px 0;}
.checkbox-row input{width:16px;height:16px;}
.checkbox-row label{margin:0;}
button{margin-top:22px;width:100%;padding:12px;border:1px solid rgba(148,247,199,.28);
border-radius:8px;background:var(--mint);color:var(--mint-ink);font-size:15px;
font-weight:700;cursor:pointer;}
button:hover{background:var(--mint-strong);}
.field-error{margin-top:6px;color:var(--red);font-size:12px;}
.error{margin:0 0 16px;padding:10px 12px;border:1px solid rgba(255,141,145,.35);
border-radius:8px;background:rgba(255,141,145,.08);color:var(--red);font-size:13px;}
.message{color:var(--ink-2);font-size:14px;line-height:1.5;}
@media (max-width:420px){body{padding:12px;}.card{padding:22px 18px;}}
"""


def _page(*, title: str, body: str) -> str:
    return (
        '<!doctype html><html><head><meta charset="utf-8">'
        '<meta name="viewport" content="width=device-width, initial-scale=1">'
        f"<title>{escape(title)}</title><style>{_STYLE}</style></head>"
        f'<body><div class="card">{body}</div></body></html>'
    )


def render_message(*, workflow_name: str, message: str) -> str:
    """Render a plain, form-less informational or error page.

    Used for an invalid or expired token, a run that already continued, or an
    execution that cannot be found -- and for the "thanks" page after a
    successful form submission.
    """
    body = f'<p class="eyebrow">{escape(workflow_name)}</p><p class="message">{escape(message)}</p>'
    return _page(title=workflow_name or "FlowOS", body=body)


def _field_id(key: str) -> str:
    return escape(f"wait-form-{key}")


def _render_field(
    field: Mapping[str, object],
    *,
    errors: Mapping[str, str],
    values: Mapping[str, object],
) -> str:
    key = str(field.get("key", ""))
    label = str(field.get("label") or key)
    field_type = str(field.get("type") or "text")
    required = bool(field.get("required", False))
    value = values.get(key, "")
    error = errors.get(key)
    field_id = _field_id(key)
    safe_key = escape(key)
    required_attr = " required" if required else ""
    error_html = f'<p class="field-error">{escape(error)}</p>' if error else ""
    label_suffix = " *" if required else ""

    if field_type == "textarea":
        return (
            f'<label for="{field_id}">{escape(label)}{label_suffix}</label>'
            f'<textarea id="{field_id}" name="{safe_key}"{required_attr}>'
            f"{escape(str(value))}</textarea>{error_html}"
        )
    if field_type == "number":
        return (
            f'<label for="{field_id}">{escape(label)}{label_suffix}</label>'
            f'<input type="number" step="any" id="{field_id}" name="{safe_key}" '
            f'value="{escape(str(value))}"{required_attr}>{error_html}'
        )
    if field_type == "boolean":
        checked = " checked" if value else ""
        return (
            '<div class="checkbox-row">'
            f'<input type="checkbox" id="{field_id}" name="{safe_key}"{checked}>'
            f'<label for="{field_id}">{escape(label)}</label></div>{error_html}'
        )
    if field_type == "select":
        options = field.get("options")
        choices = ""
        if isinstance(options, Sequence) and not isinstance(options, (str, bytes)):
            for option in options:
                text = str(option)
                selected = " selected" if str(value) == text else ""
                choices += f'<option value="{escape(text)}"{selected}>{escape(text)}</option>'
        return (
            f'<label for="{field_id}">{escape(label)}{label_suffix}</label>'
            f'<select id="{field_id}" name="{safe_key}"{required_attr}>{choices}</select>'
            f"{error_html}"
        )
    # "text", and any unrecognized type -- rendered as plain text rather than
    # dropped, so an author sees the field even if it fails deploy validation.
    return (
        f'<label for="{field_id}">{escape(label)}{label_suffix}</label>'
        f'<input type="text" id="{field_id}" name="{safe_key}" '
        f'value="{escape(str(value))}"{required_attr}>{error_html}'
    )


def render_form(
    *,
    workflow_name: str,
    reason: str | None,
    form: Mapping[str, object] | None,
    action_url: str,
    token: str,
    errors: Mapping[str, str] | None = None,
    values: Mapping[str, object] | None = None,
) -> str:
    """Render the resume form page: field inputs, or a bare Continue button.

    ``token`` is carried as a hidden field rather than a query string or
    header, since the whole point is that the submitter has nothing but this
    page. ``errors``/``values`` re-populate a failed submission's field
    values and per-field messages when re-rendering after a ``422``.
    """
    errors = errors or {}
    values = values or {}
    title = form.get("title") if form is not None else None
    heading = str(title) if isinstance(title, str) and title.strip() else "Resume this run"

    parts = [f'<p class="eyebrow">{escape(workflow_name)}</p>', f"<h1>{escape(heading)}</h1>"]
    if reason:
        parts.append(f'<p class="reason">{escape(reason)}</p>')
    if errors.get("_form"):
        parts.append(f'<div class="error">{escape(errors["_form"])}</div>')

    parts.append(f'<form method="post" action="{escape(action_url)}">')
    parts.append(f'<input type="hidden" name="token" value="{escape(token)}">')
    fields = form.get("fields") if form is not None else None
    if isinstance(fields, Sequence) and not isinstance(fields, (str, bytes)):
        parts.extend(
            _render_field(field, errors=errors, values=values)
            for field in fields
            if isinstance(field, Mapping)
        )
    parts.append('<button type="submit">Continue</button></form>')

    return _page(title=heading, body="".join(parts))


def coerce_form_payload(
    form: Mapping[str, object] | None,
    posted: Mapping[str, str],
) -> tuple[dict[str, object], dict[str, str], dict[str, object]]:
    """Turn posted form fields into a resume payload, per the wait node's form.

    Returns ``(payload, errors, display_values)``:

    * ``payload`` holds each field's value coerced to its declared type --
      ``number`` to ``float``, ``boolean`` to whether the checkbox's key was
      present at all in ``posted`` (an unchecked HTML checkbox submits
      nothing), everything else as the posted string.
    * ``errors`` maps a field ``key`` to a message when a required field was
      left blank or a ``number`` field could not be parsed; a non-empty
      mapping means the payload is incomplete and the caller should re-render
      the form instead of resuming.
    * ``display_values`` echoes what was submitted (including invalid
      entries) so a re-rendered form does not clear what the submitter typed.

    ``form`` being ``None`` (the node declares no form) returns all-empty
    results: there is nothing to coerce, and the resume payload is ``{}``.
    """
    payload: dict[str, object] = {}
    errors: dict[str, str] = {}
    display_values: dict[str, object] = {}
    if form is None:
        return payload, errors, display_values
    fields = form.get("fields")
    if not isinstance(fields, Sequence) or isinstance(fields, (str, bytes)):
        return payload, errors, display_values

    for field in fields:
        if not isinstance(field, Mapping):
            continue
        key = str(field.get("key", ""))
        if not key:
            continue
        field_type = str(field.get("type") or "text")
        required = bool(field.get("required", False))
        raw = posted.get(key)

        if field_type == "boolean":
            checked = raw is not None
            payload[key] = checked
            display_values[key] = checked
            continue

        display_values[key] = raw if raw is not None else ""
        if raw is None or raw == "":
            if required:
                errors[key] = "This field is required."
            continue

        if field_type == "number":
            try:
                payload[key] = float(raw)
            except ValueError:
                errors[key] = "This field must be a number."
            continue

        payload[key] = raw

    return payload, errors, display_values
