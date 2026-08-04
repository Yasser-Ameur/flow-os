import { useEffect, useMemo, useState } from 'react'
import type { FormEvent } from 'react'

import { ApiError } from '../api/client'
import {
  Badge,
  Button,
  Card,
  EmptyState,
  ErrorBanner,
  Input,
  Modal,
  Select,
  Spinner,
} from '../components/ui'
import { useAuth } from '../store/auth'
import { useCredentials } from '../store/credentials'

const CREDENTIAL_TYPES = [
  { value: 'api_key', label: 'API key', fields: [{ key: 'api_key', label: 'API key' }] },
  { value: 'bearer', label: 'Bearer token', fields: [{ key: 'token', label: 'Token' }] },
  {
    value: 'basic',
    label: 'Basic auth',
    fields: [
      { key: 'username', label: 'Username' },
      { key: 'password', label: 'Password' },
    ],
  },
]

function CreateCredentialDialog({ onClose }: { onClose: () => void }) {
  const create = useCredentials((state) => state.create)
  const [name, setName] = useState('')
  const [credentialType, setCredentialType] = useState('api_key')
  const [values, setValues] = useState<Record<string, string>>({})
  const [error, setError] = useState<string | null>(null)
  const [busy, setBusy] = useState(false)

  const fields = useMemo(
    () => CREDENTIAL_TYPES.find((type) => type.value === credentialType)?.fields ?? [],
    [credentialType],
  )

  async function onSubmit(event: FormEvent) {
    event.preventDefault()
    setError(null)
    const payload: Record<string, string> = {}
    for (const field of fields) {
      const value = values[field.key]?.trim() ?? ''
      if (value === '') {
        setError(`${field.label} is required`)
        return
      }
      payload[field.key] = value
    }
    const trimmed = name.trim()
    if (trimmed === '') {
      setError('name is required')
      return
    }
    setBusy(true)
    try {
      await create(trimmed, credentialType, payload)
      onClose()
    } catch (err) {
      setError(err instanceof ApiError ? err.message : 'failed to create credential')
      setBusy(false)
    }
  }

  return (
    <Modal title="New credential" onClose={onClose}>
      <form onSubmit={onSubmit} className="flex flex-col gap-4">
        <Input label="Name" value={name} onChange={(event) => setName(event.target.value)} required autoFocus />
        <Select
          label="Type"
          value={credentialType}
          onChange={(event) => {
            setCredentialType(event.target.value)
            setValues({})
          }}
        >
          {CREDENTIAL_TYPES.map((type) => (
            <option key={type.value} value={type.value}>
              {type.label}
            </option>
          ))}
        </Select>
        {fields.map((field) => (
          <Input
            key={field.key}
            label={field.label}
            type="password"
            value={values[field.key] ?? ''}
            onChange={(event) => setValues((current) => ({ ...current, [field.key]: event.target.value }))}
            required
            autoComplete="off"
          />
        ))}
        {error !== null && <ErrorBanner message={error} />}
        <div className="flex justify-end gap-2">
          <Button variant="ghost" onClick={onClose}>
            Cancel
          </Button>
          <Button type="submit" disabled={busy}>
            {busy ? 'Creating…' : 'Create'}
          </Button>
        </div>
      </form>
    </Modal>
  )
}

export function CredentialsPage() {
  const credentials = useCredentials((state) => state.credentials)
  const loading = useCredentials((state) => state.loading)
  const error = useCredentials((state) => state.error)
  const load = useCredentials((state) => state.load)
  const remove = useCredentials((state) => state.remove)
  const hasPermission = useAuth((state) => state.hasPermission)
  const [showCreate, setShowCreate] = useState(false)
  const [actionError, setActionError] = useState<string | null>(null)

  useEffect(() => {
    void load()
  }, [load])

  const canWrite = hasPermission('credential.write')

  async function onDelete(id: string, name: string) {
    setActionError(null)
    if (!window.confirm(`Delete credential "${name}"? This cannot be undone.`)) {
      return
    }
    try {
      await remove(id)
    } catch (err) {
      setActionError(err instanceof ApiError ? err.message : 'failed to delete credential')
    }
  }

  return (
    <div className="p-8">
      <div className="mb-6 flex items-center justify-between">
        <div>
          <h1 className="text-xl font-semibold">Credentials</h1>
          <p className="text-sm text-slate-400">Secrets available to nodes in your workflows.</p>
        </div>
        <div className="flex items-center gap-2">
          <Button variant="secondary" onClick={() => void load()} disabled={loading}>
            {loading ? <Spinner /> : 'Refresh'}
          </Button>
          {canWrite && <Button onClick={() => setShowCreate(true)}>New credential</Button>}
        </div>
      </div>

      {actionError !== null && (
        <div className="mb-4">
          <ErrorBanner message={actionError} />
        </div>
      )}
      {error !== null && (
        <div className="mb-4">
          <ErrorBanner message={error} />
        </div>
      )}

      {credentials.length === 0 && !loading && error === null ? (
        <EmptyState
          title="No credentials yet"
          hint={canWrite ? 'Add a credential to make secrets available to nodes.' : undefined}
        />
      ) : (
        <Card>
          <table className="w-full text-left text-sm">
            <thead>
              <tr className="border-b border-slate-800 text-xs uppercase tracking-wide text-slate-400">
                <th className="px-4 py-3 font-medium">Name</th>
                <th className="px-4 py-3 font-medium">Type</th>
                <th className="px-4 py-3 font-medium">Actions</th>
              </tr>
            </thead>
            <tbody>
              {credentials.map((credential) => (
                <tr key={credential.credential_id} className="border-b border-slate-800/60 last:border-0">
                  <td className="px-4 py-3 font-medium text-slate-200">{credential.name}</td>
                  <td className="px-4 py-3">
                    <Badge>{credential.credential_type}</Badge>
                  </td>
                  <td className="px-4 py-3">
                    {canWrite && (
                      <Button variant="danger" onClick={() => void onDelete(credential.credential_id, credential.name)}>
                        Delete
                      </Button>
                    )}
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </Card>
      )}

      {showCreate && <CreateCredentialDialog onClose={() => setShowCreate(false)} />}
    </div>
  )
}
