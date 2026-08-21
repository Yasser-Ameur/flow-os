import { useEffect, useMemo, useState } from 'react'
import type { FormEvent } from 'react'

import { ApiError } from '../api/client'
import type { CredentialSummary } from '../api/types'
import {
  Badge,
  Button,
  Card,
  ConfirmDialog,
  EmptyState,
  ErrorBanner,
  Input,
  Modal,
  PageHeader,
  Select,
  Spinner,
} from '../components/ui'
import { Icon } from '../components/icons'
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
  const [deleteTarget, setDeleteTarget] = useState<CredentialSummary | null>(null)
  const [deleting, setDeleting] = useState(false)
  const [query, setQuery] = useState('')

  useEffect(() => {
    void load()
  }, [load])

  const canWrite = hasPermission('credential.write')
  const visibleCredentials = useMemo(() => {
    const normalized = query.trim().toLowerCase()
    return normalized === '' ? credentials : credentials.filter((credential) => `${credential.name} ${credential.credential_type}`.toLowerCase().includes(normalized))
  }, [credentials, query])

  async function onDelete(id: string) {
    setActionError(null)
    setDeleting(true)
    try {
      await remove(id)
      setDeleteTarget(null)
    } catch (err) {
      setActionError(err instanceof ApiError ? err.message : 'failed to delete credential')
    } finally {
      setDeleting(false)
    }
  }

  return (
    <div className="page-shell">
      <PageHeader eyebrow="Secret store" title="Credentials" description="Encrypted references available to authorized workflow nodes." actions={
        <>
          <Button variant="secondary" onClick={() => void load()} disabled={loading}>
            {loading ? <Spinner label="Refreshing credentials" /> : <><Icon name="refresh" size={14} /> Refresh</>}
          </Button>
          {canWrite && <Button onClick={() => setShowCreate(true)}><Icon name="plus" size={14} /> New credential</Button>}
        </>
      } />

      <div className="metric-strip" aria-label="Credential summary">
        <div className="metric-item"><span className="metric-label">Stored</span><span className="metric-value">{credentials.length}<small className="metric-note">references</small></span></div>
        <div className="metric-item"><span className="metric-label">Exposure</span><span className="metric-value">Masked</span></div>
        <div className="metric-item"><span className="metric-label">Access</span><span className="metric-value">{canWrite ? 'Managed' : 'Read only'}</span></div>
        <div className="metric-item"><span className="metric-label">Storage</span><span className="metric-value">Server-side</span></div>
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
          <div className="section-heading">
            <div className="node-search" style={{ margin: 0, width: 240 }}><Icon name="search" size={14} /><input value={query} onChange={(event) => setQuery(event.target.value)} placeholder="Find a credential…" aria-label="Search credentials" /></div>
            <span className="metric-note">Secrets are never displayed</span>
          </div>
          <table className="responsive-table w-full text-left text-sm">
            <thead>
              <tr className="border-b border-slate-800 text-xs uppercase tracking-wide text-slate-400">
                <th className="px-4 py-3 font-medium">Name</th>
                <th className="px-4 py-3 font-medium">Type</th>
                <th className="px-4 py-3 font-medium">Actions</th>
              </tr>
            </thead>
            <tbody>
              {visibleCredentials.map((credential) => (
                <tr key={credential.credential_id} className="border-b border-slate-800/60 last:border-0">
                  <td className="px-4 py-3" data-label="Credential"><span className="table-primary">{credential.name}</span><span className="table-secondary mono">{credential.credential_id.slice(0, 8)}</span></td>
                  <td className="px-4 py-3" data-label="Type">
                    <Badge>{credential.credential_type}</Badge>
                  </td>
                  <td className="px-4 py-3" data-label="Actions">
                    {canWrite && (
                      <Button className="ml-auto" variant="danger" onClick={() => setDeleteTarget(credential)}>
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
      {deleteTarget !== null && (
        <ConfirmDialog
          title="Delete credential"
          description={`Delete “${deleteTarget.name}”? Workflows that reference it will need another credential.`}
          confirmLabel="Delete credential"
          busy={deleting}
          onClose={() => setDeleteTarget(null)}
          onConfirm={() => void onDelete(deleteTarget.credential_id)}
        />
      )}
    </div>
  )
}
