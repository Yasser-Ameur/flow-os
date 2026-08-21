import { useMemo } from 'react'

import type { CredentialSummary, NodeManifestRead } from '../../api/types'
import {
  coerceFieldValue,
  displayValue,
  parseConfigSchema,
  validateField,
  type SchemaField,
} from '../../lib/schema'
import { Input, Select } from '../ui'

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
  readOnly,
  onChange,
}: NodeConfigFormProps) {
  const schema = useMemo(() => parseConfigSchema(manifest.config_schema), [manifest.config_schema])
  const requirements = manifest.required_credentials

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
      {schema.fields.map((field) => (
        <FieldControl
          key={field.name}
          field={field}
          value={config[field.name]}
          readOnly={readOnly}
          onChange={(value) => setValue(field.name, value)}
        />
      ))}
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
  value: unknown
  readOnly: boolean
  onChange: (value: unknown) => void
}

function FieldControl({ field, value, readOnly, onChange }: FieldControlProps) {
  const effective = value === undefined ? field.defaultValue : value
  const error = validateField(field, value)
  const label = field.required ? `${field.name} *` : field.name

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
