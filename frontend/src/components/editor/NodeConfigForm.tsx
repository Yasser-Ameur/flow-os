import { useMemo } from 'react'

import type { CredentialSummary, NodeManifestRead, WorkflowSummary } from '../../api/types'
import {
  coerceFieldValue,
  displayValue,
  parseConfigSchema,
  validateField,
  type SchemaField,
} from '../../lib/schema'
import { emptyWaitFormField, parseWaitForm, serializeWaitForm, WAIT_FORM_FIELD_TYPES } from '../../lib/waitForm'
import {
  localInputToResumeAt,
  readWaitMode,
  resumeAtToLocalInput,
  visibleWaitFields,
  waitTimeoutLabel,
} from '../../lib/waitMode'
import { Button, Input, Select } from '../ui'

const SUB_WORKFLOW_NODE_TYPE = 'core.workflow.call'
const WAIT_NODE_TYPE = 'core.wait'

/**
 * The `config["credential"]` convention: a node names the stored credential
 * satisfying its declared requirements. Kept in one place so the form and the
 * engine agree on the key.
 */
const CREDENTIAL_KEY = 'credential'

interface NodeConfigFormProps {
  manifest: NodeManifestRead
  config: Record<string, unknown>
  credentials: CredentialSummary[]
  /** Other workflows this one may call; only consulted for core.workflow.call's workflow_id field. */
  workflows?: WorkflowSummary[]
  readOnly: boolean
  onChange: (config: Record<string, unknown>) => void
}

/**
 * Renders a node's configuration from its manifest — never from its node type.
 *
 * Every control comes from `config_schema` and `required_credentials`, so an
 * integration installed tomorrow is configurable without touching the editor.
 */
export function NodeConfigForm({
  manifest,
  config,
  credentials,
  workflows = [],
  readOnly,
  onChange,
}: NodeConfigFormProps) {
  const schema = useMemo(() => parseConfigSchema(manifest.config_schema), [manifest.config_schema])
  const requirements = manifest.required_credentials
  const isSubWorkflow = manifest.node_type === SUB_WORKFLOW_NODE_TYPE
  const isWait = manifest.node_type === WAIT_NODE_TYPE
  const waitMode = isWait ? readWaitMode(config) : null
  const waitVisible = waitMode === null ? null : new Set(['mode', ...visibleWaitFields(waitMode)])

  function setValue(name: string, value: unknown) {
    const next = { ...config }
    if (value === undefined) {
      delete next[name]
    } else {
      next[name] = value
    }
    onChange(next)
  }

  if (schema.empty && requirements.length === 0) {
    return (
      <p className="text-sm text-slate-400">
        This node takes no configuration. Use the JSON tab to set values the manifest does not
        describe.
      </p>
    )
  }

  return (
    <div className="flex flex-col gap-4">
      {requirements.length > 0 && (
        <CredentialSelector
          requirements={requirements}
          credentials={credentials}
          value={config[CREDENTIAL_KEY]}
          readOnly={readOnly}
          onChange={(value) => setValue(CREDENTIAL_KEY, value)}
        />
      )}
      {schema.fields.map((field) => {
        if (isSubWorkflow && field.name === 'workflow_id') {
          return (
            <WorkflowIdSelect
              key={field.name}
              workflows={workflows}
              value={typeof config.workflow_id === 'string' ? config.workflow_id : ''}
              required={field.required}
              readOnly={readOnly}
              onChange={(value) => setValue('workflow_id', value)}
            />
          )
        }
        if (waitVisible !== null && !waitVisible.has(field.name)) {
          return null
        }
        if (isWait && field.name === 'resume_at') {
          return (
            <label key={field.name} className="block">
              <span className="mb-1 block text-xs font-medium text-slate-400">Resume at</span>
              <input
                type="datetime-local"
                className="w-full rounded-md border border-slate-700 bg-slate-900 px-3 py-1.5 text-xs text-slate-100 outline-none focus:border-indigo-500"
                value={resumeAtToLocalInput(config.resume_at)}
                disabled={readOnly}
                onChange={(event) => setValue('resume_at', localInputToResumeAt(event.target.value))}
              />
            </label>
          )
        }
        if (isWait && field.name === 'form') {
          return (
            <WaitFormFieldsEditor
              key={field.name}
              value={config.form}
              readOnly={readOnly}
              onChange={(value) => setValue('form', value)}
            />
          )
        }
        return (
          <FieldControl
            key={field.name}
            field={field}
            label={isWait && field.name === 'timeout_seconds' && waitMode !== null
              ? waitTimeoutLabel(waitMode)
              : undefined}
            value={config[field.name]}
            readOnly={readOnly}
            onChange={(value) => setValue(field.name, value)}
          />
        )
      })}
    </div>
  )
}

interface WorkflowIdSelectProps {
  workflows: WorkflowSummary[]
  value: string
  required: boolean
  readOnly: boolean
  onChange: (value: string | undefined) => void
}

/** For core.workflow.call only: workflow_id as a select of the other workflows, not a free-text id. */
function WorkflowIdSelect({ workflows, value, required, readOnly, onChange }: WorkflowIdSelectProps) {
  return (
    <Select
      label={required ? 'Workflow *' : 'Workflow'}
      value={value}
      disabled={readOnly}
      onChange={(event) => onChange(event.target.value === '' ? undefined : event.target.value)}
    >
      <option value="">Select a workflow…</option>
      {workflows.map((workflow) => (
        <option key={workflow.id} value={workflow.id}>{workflow.name}</option>
      ))}
    </Select>
  )
}

interface WaitFormFieldsEditorProps {
  value: unknown
  readOnly: boolean
  onChange: (value: Record<string, unknown> | null) => void
}

/** For core.wait only: a small fields table for `config.form`, writing the same JSON shape the raw JSON tab does. */
function WaitFormFieldsEditor({ value, readOnly, onChange }: WaitFormFieldsEditorProps) {
  const form = parseWaitForm(value)

  if (form === null) {
    return (
      <div className="rounded-md border border-slate-800 bg-slate-950/40 p-3">
        <p className="mb-2 text-xs text-slate-400">
          No form configured — the paused run shows a bare Continue button.
        </p>
        <Button
          variant="secondary"
          disabled={readOnly}
          onClick={() => onChange(serializeWaitForm({ title: '', fields: [] }))}
        >
          Add a form
        </Button>
      </div>
    )
  }

  function update(next: NonNullable<typeof form> | null) {
    onChange(next === null ? null : serializeWaitForm(next))
  }

  return (
    <div className="rounded-md border border-slate-800 bg-slate-950/40 p-3">
      <div className="mb-3 flex items-end justify-between gap-2">
        <Input
          label="Form title"
          value={form.title}
          disabled={readOnly}
          onChange={(event) => update({ ...form, title: event.target.value })}
        />
        <Button variant="ghost" disabled={readOnly} onClick={() => update(null)}>
          Remove form
        </Button>
      </div>
      <div className="flex flex-col gap-3">
        {form.fields.map((field, index) => (
          <div key={index} className="rounded-md border border-slate-800 bg-slate-950/60 p-2">
            <div className="grid grid-cols-2 gap-2">
              <Input
                label="Key"
                value={field.key}
                disabled={readOnly}
                onChange={(event) => update({
                  ...form,
                  fields: form.fields.map((f, i) => (i === index ? { ...f, key: event.target.value } : f)),
                })}
              />
              <Input
                label="Label"
                value={field.label}
                disabled={readOnly}
                onChange={(event) => update({
                  ...form,
                  fields: form.fields.map((f, i) => (i === index ? { ...f, label: event.target.value } : f)),
                })}
              />
            </div>
            <div className="mt-2 grid grid-cols-2 gap-2">
              <Select
                label="Type"
                value={field.type}
                disabled={readOnly}
                onChange={(event) => update({
                  ...form,
                  fields: form.fields.map((f, i) => (i === index
                    ? { ...f, type: event.target.value as (typeof WAIT_FORM_FIELD_TYPES)[number] }
                    : f)),
                })}
              >
                {WAIT_FORM_FIELD_TYPES.map((type) => <option key={type} value={type}>{type}</option>)}
              </Select>
              <label className="flex items-center gap-2 pb-1.5">
                <input
                  type="checkbox"
                  className="h-4 w-4 rounded border-slate-700 bg-slate-900"
                  checked={field.required}
                  disabled={readOnly}
                  onChange={(event) => update({
                    ...form,
                    fields: form.fields.map((f, i) => (i === index ? { ...f, required: event.target.checked } : f)),
                  })}
                />
                <span className="text-xs font-medium text-slate-400">Required</span>
              </label>
            </div>
            {field.type === 'select' && (
              <Input
                label="Options (comma separated)"
                value={field.options.join(', ')}
                disabled={readOnly}
                onChange={(event) => update({
                  ...form,
                  fields: form.fields.map((f, i) => (i === index
                    ? { ...f, options: event.target.value.split(',').map((option) => option.trim()).filter((option) => option !== '') }
                    : f)),
                })}
              />
            )}
            <Button
              variant="danger"
              disabled={readOnly}
              onClick={() => update({ ...form, fields: form.fields.filter((_, i) => i !== index) })}
            >
              Remove field
            </Button>
          </div>
        ))}
      </div>
      <Button
        variant="secondary"
        disabled={readOnly}
        onClick={() => update({ ...form, fields: [...form.fields, emptyWaitFormField(form.fields.length)] })}
      >
        Add field
      </Button>
    </div>
  )
}

interface CredentialSelectorProps {
  requirements: NodeManifestRead['required_credentials']
  credentials: CredentialSummary[]
  value: unknown
  readOnly: boolean
  onChange: (value: unknown) => void
}

function CredentialSelector({
  requirements,
  credentials,
  value,
  readOnly,
  onChange,
}: CredentialSelectorProps) {
  const required = requirements.filter((requirement) => !requirement.optional)
  const selected = typeof value === 'string' ? value : ''
  // Only credentials of a type the node asks for can satisfy it, so offering
  // the rest would just invite a run-time failure.
  const wanted = new Set(requirements.map((requirement) => requirement.credential_type))
  const usable = credentials.filter((credential) => wanted.has(credential.credential_type))
  const missing = required.length > 0 && selected === '' && usable.length === 0

  return (
    <div className="rounded-md border border-slate-800 bg-slate-950/40 p-3">
      <Select
        label="Credential"
        value={selected}
        disabled={readOnly}
        onChange={(event) => onChange(event.target.value === '' ? undefined : event.target.value)}
      >
        <option value="">
          {required.length > 0 ? 'Select a credential…' : 'None (optional)'}
        </option>
        {usable.map((credential) => (
          <option key={credential.credential_id} value={credential.name}>
            {credential.name} ({credential.credential_type})
          </option>
        ))}
      </Select>
      <ul className="mt-2 space-y-0.5 text-xs text-slate-500">
        {requirements.map((requirement) => (
          <li key={requirement.name}>
            <span className="font-mono text-slate-400">{requirement.name}</span>
            <span> · {requirement.credential_type}</span>
            {requirement.optional && <span> · optional</span>}
            {requirement.purpose !== '' && <span> — {requirement.purpose}</span>}
          </li>
        ))}
      </ul>
      {missing && (
        <p className="mt-2 text-xs text-amber-400">
          No stored credential of the required type. Add one in Credentials first.
        </p>
      )}
    </div>
  )
}

interface FieldControlProps {
  field: SchemaField
  /** Overrides the label the field's own name would otherwise produce (e.g. core.wait's timeout_seconds in interval mode). */
  label?: string
  value: unknown
  readOnly: boolean
  onChange: (value: unknown) => void
}

function FieldControl({ field, label: labelOverride, value, readOnly, onChange }: FieldControlProps) {
  const effective = value === undefined ? field.defaultValue : value
  const error = validateField(field, value)
  const baseLabel = labelOverride ?? field.name
  const label = field.required ? `${baseLabel} *` : baseLabel

  return (
    <div>
      {field.kind === 'boolean' ? (
        <label className="flex items-center gap-2">
          <input
            type="checkbox"
            className="h-4 w-4 rounded border-slate-700 bg-slate-900"
            checked={effective === true}
            disabled={readOnly}
            onChange={(event) => onChange(event.target.checked)}
          />
          <span className="text-xs font-medium text-slate-400">{label}</span>
        </label>
      ) : field.kind === 'enum' ? (
        <Select
          label={label}
          value={effective === undefined ? '' : String(effective)}
          disabled={readOnly}
          onChange={(event) => onChange(event.target.value === '' ? undefined : event.target.value)}
        >
          <option value="">—</option>
          {field.options?.map((option) => (
            <option key={option} value={option}>
              {option}
            </option>
          ))}
        </Select>
      ) : field.multiline || field.kind === 'json' ? (
        <label className="block">
          <span className="mb-1 block text-xs font-medium text-slate-400">{label}</span>
          <textarea
            rows={field.kind === 'json' ? 5 : 3}
            className="w-full rounded-md border border-slate-700 bg-slate-900 px-3 py-1.5 font-mono text-xs text-slate-100 outline-none placeholder:text-slate-500 focus:border-indigo-500"
            value={displayValue(field, effective)}
            disabled={readOnly}
            placeholder={field.kind === 'json' ? '{ }' : undefined}
            onChange={(event) => onChange(coerceFieldValue(field, event.target.value))}
          />
        </label>
      ) : (
        <Input
          label={label}
          // Secret-aware: a value the schema (or its name) marks as secret is
          // masked so it is not shoulder-surfed out of the editor. Secrets
          // belong in the credential store, not in node config — the helper
          // text below says so.
          type={field.secret ? 'password' : field.kind === 'string' ? 'text' : 'number'}
          value={displayValue(field, effective)}
          disabled={readOnly}
          autoComplete={field.secret ? 'off' : undefined}
          onChange={(event) => onChange(coerceFieldValue(field, event.target.value))}
        />
      )}
      {field.description !== '' && (
        <p className="mt-1 text-xs text-slate-500">{field.description}</p>
      )}
      {field.secret && (
        <p className="mt-1 text-xs text-amber-400">
          Prefer a stored credential over an inline secret.
        </p>
      )}
      {error !== null && value !== undefined && (
        <p className="mt-1 text-xs text-rose-400">{error}</p>
      )}
      {error === 'required' && value === undefined && field.defaultValue === undefined && (
        <p className="mt-1 text-xs text-rose-400">required</p>
      )}
    </div>
  )
}
