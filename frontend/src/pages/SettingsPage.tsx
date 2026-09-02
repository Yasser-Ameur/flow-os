import { useEffect, useState } from 'react'
import type { FormEvent } from 'react'

import { api, ApiError } from '../api/client'
import type { AuditEventRead, NodeManifestRead, Plugin, User } from '../api/types'
import {
  Badge,
  Button,
  Card,
  EmptyState,
  ErrorBanner,
  Input,
  Modal,
  PageHeader,
  Spinner,
} from '../components/ui'
import { useAuth } from '../store/auth'

function SectionCard({ title, children }: { title: string; children: React.ReactNode }) {
  return (
    <Card>
      <div className="section-heading">
        <h2>{title}</h2>
      </div>
      <div className="p-4">{children}</div>
    </Card>
  )
}

function CreateUserDialog({ onCreated, onClose }: { onCreated: () => void; onClose: () => void }) {
  const [email, setEmail] = useState('')
  const [password, setPassword] = useState('')
  const [roles, setRoles] = useState<string[]>([])
  const [error, setError] = useState<string | null>(null)
  const [busy, setBusy] = useState(false)

  function toggleRole(role: string) {
    setRoles((current) => (current.includes(role) ? current.filter((r) => r !== role) : [...current, role]))
  }

  async function onSubmit(event: FormEvent) {
    event.preventDefault()
    setError(null)
    if (roles.length === 0) {
      setError('select at least one role')
      return
    }
    setBusy(true)
    try {
      await api.createUser(email, password, roles)
      onCreated()
    } catch (err) {
      setError(err instanceof ApiError ? err.message : 'failed to create user')
      setBusy(false)
    }
  }

  return (
    <Modal title="New user" onClose={onClose}>
      <form onSubmit={onSubmit} className="flex flex-col gap-4">
        <Input label="Email" type="email" value={email} onChange={(event) => setEmail(event.target.value)} required autoFocus />
        <Input
          label="Password"
          type="password"
          value={password}
          onChange={(event) => setPassword(event.target.value)}
          required
          minLength={8}
          autoComplete="new-password"
        />
        <fieldset>
          <legend className="mb-1 text-xs font-medium text-slate-400">Roles</legend>
          <div className="flex flex-col gap-1.5">
            {(['viewer', 'operator', 'admin'] as const).map((role) => (
              <label key={role} className="flex items-center gap-2 text-sm text-slate-200">
                <input
                  type="checkbox"
                  checked={roles.includes(role)}
                  onChange={() => toggleRole(role)}
                  className="rounded border-slate-600 bg-slate-800 text-indigo-500"
                />
                {role}
              </label>
            ))}
          </div>
        </fieldset>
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

function AccountSection() {
  const user = useAuth((state) => state.user)
  return (
    <SectionCard title="Account">
      <dl className="grid grid-cols-2 gap-4">
        <div>
          <dt className="text-xs text-slate-500">Email</dt>
          <dd className="text-sm text-slate-200">{user?.email ?? '—'}</dd>
        </div>
        <div>
          <dt className="text-xs text-slate-500">Id</dt>
          <dd className="font-mono text-sm text-slate-200">{user?.id ?? '—'}</dd>
        </div>
        <div className="col-span-2">
          <dt className="text-xs text-slate-500">Roles</dt>
          <dd className="mt-1 flex flex-wrap gap-1">
            {user?.roles.map((role) => <Badge key={role}>{role}</Badge>)}
          </dd>
        </div>
      </dl>
    </SectionCard>
  )
}

function UsersSection() {
  const [users, setUsers] = useState<User[]>([])
  const [loading, setLoading] = useState(true)
  const [error, setError] = useState<string | null>(null)
  const [showCreate, setShowCreate] = useState(false)

  async function load() {
    setLoading(true)
    setError(null)
    try {
      setUsers(await api.listUsers())
    } catch (err) {
      setError(err instanceof ApiError ? err.message : 'failed to load users')
    } finally {
      setLoading(false)
    }
  }

  useEffect(() => {
    void load()
  }, [])

  return (
    <SectionCard title="Users">
      {error !== null && (
        <div className="mb-4">
          <ErrorBanner message={error} />
        </div>
      )}
      <div className="mb-4 flex justify-end">
        <Button onClick={() => setShowCreate(true)}>New user</Button>
      </div>
      {loading ? (
        <div className="flex justify-center py-8">
          <Spinner />
        </div>
      ) : users.length === 0 ? (
        <EmptyState title="No users" hint="Create a user to grant access to the control plane." />
      ) : (
        <table className="responsive-table w-full text-left text-sm">
          <thead>
            <tr className="border-b border-slate-800 text-xs uppercase tracking-wide text-slate-400">
              <th className="py-2 pr-4 font-medium">Email</th>
              <th className="py-2 font-medium">Roles</th>
            </tr>
          </thead>
          <tbody>
            {users.map((user) => (
              <tr key={user.id} className="border-b border-slate-800/60 last:border-0">
                <td className="py-2 pr-4 text-slate-200" data-label="Email">{user.email}</td>
                <td className="py-2" data-label="Roles">
                  <div className="flex flex-wrap gap-1">
                    {user.roles.map((role) => <Badge key={role}>{role}</Badge>)}
                  </div>
                </td>
              </tr>
            ))}
          </tbody>
        </table>
      )}
      {showCreate && (
        <CreateUserDialog
          onCreated={() => {
            void load()
            setShowCreate(false)
          }}
          onClose={() => setShowCreate(false)}
        />
      )}
    </SectionCard>
  )
}

function AuditSection() {
  const [events, setEvents] = useState<AuditEventRead[]>([])
  const [loading, setLoading] = useState(true)
  const [error, setError] = useState<string | null>(null)

  useEffect(() => {
    let cancelled = false
    async function load() {
      setLoading(true)
      setError(null)
      try {
        const loaded = await api.listAudit()
        if (!cancelled) {
          setEvents(loaded)
        }
      } catch (err) {
        if (!cancelled) {
          setError(err instanceof ApiError ? err.message : 'failed to load audit log')
        }
      } finally {
        if (!cancelled) {
          setLoading(false)
        }
      }
    }
    void load()
    return () => {
      cancelled = true
    }
  }, [])

  return (
    <SectionCard title="Audit log">
      {error !== null && (
        <div className="mb-4">
          <ErrorBanner message={error} />
        </div>
      )}
      {loading ? (
        <div className="flex justify-center py-8">
          <Spinner />
        </div>
      ) : events.length === 0 ? (
        <EmptyState title="No audit events yet" hint="Sensitive actions are recorded here." />
      ) : (
        <table className="responsive-table w-full text-left text-sm">
          <thead>
            <tr className="border-b border-slate-800 text-xs uppercase tracking-wide text-slate-400">
              <th className="py-2 pr-4 font-medium">Time</th>
              <th className="py-2 pr-4 font-medium">Actor</th>
              <th className="py-2 pr-4 font-medium">Action</th>
              <th className="py-2 pr-4 font-medium">Resource</th>
              <th className="py-2 font-medium">Outcome</th>
            </tr>
          </thead>
          <tbody>
            {events.map((event) => (
              <tr key={event.audit_id} className="border-b border-slate-800/60 last:border-0">
                <td className="py-2 pr-4 text-slate-400" data-label="Time">{new Date(event.created_at).toLocaleString()}</td>
                <td className="py-2 pr-4 font-mono text-xs text-slate-400" data-label="Actor">
                  {event.actor_id?.slice(0, 8) ?? 'system'}
                </td>
                <td className="py-2 pr-4 text-slate-200" data-label="Action">{event.action}</td>
                <td className="py-2 pr-4 text-slate-400" data-label="Resource">
                  {event.resource_type}
                  {event.resource_id !== null ? `:${event.resource_id.slice(0, 8)}` : ''}
                </td>
                <td className="py-2" data-label="Outcome">
                  <Badge color={event.outcome === 'success' ? 'green' : 'red'}>{event.outcome}</Badge>
                </td>
              </tr>
            ))}
          </tbody>
        </table>
      )}
    </SectionCard>
  )
}

function NodesSection() {
  const [manifests, setManifests] = useState<NodeManifestRead[]>([])
  const [loading, setLoading] = useState(true)
  const [error, setError] = useState<string | null>(null)

  useEffect(() => {
    let cancelled = false
    async function load() {
      setLoading(true)
      setError(null)
      try {
        const loaded = await api.listNodes()
        if (!cancelled) {
          setManifests(loaded)
        }
      } catch (err) {
        if (!cancelled) {
          setError(err instanceof ApiError ? err.message : 'failed to load node registry')
        }
      } finally {
        if (!cancelled) {
          setLoading(false)
        }
      }
    }
    void load()
    return () => {
      cancelled = true
    }
  }, [])

  return (
    <SectionCard title="Node registry">
      {error !== null && (
        <div className="mb-4">
          <ErrorBanner message={error} />
        </div>
      )}
      {loading ? (
        <div className="flex justify-center py-8">
          <Spinner />
        </div>
      ) : manifests.length === 0 ? (
        <EmptyState title="No node types registered" />
      ) : (
        <table className="responsive-table w-full text-left text-sm">
          <thead>
            <tr className="border-b border-slate-800 text-xs uppercase tracking-wide text-slate-400">
              <th className="py-2 pr-4 font-medium">Name</th>
              <th className="py-2 pr-4 font-medium">Type</th>
              <th className="py-2 pr-4 font-medium">Category</th>
              <th className="py-2 font-medium">Version</th>
            </tr>
          </thead>
          <tbody>
            {manifests.map((manifest) => (
              <tr key={manifest.node_type} className="border-b border-slate-800/60 last:border-0">
                <td className="py-2 pr-4 font-medium text-slate-200" data-label="Name">{manifest.display_name}</td>
                <td className="py-2 pr-4 font-mono text-xs text-slate-400" data-label="Type">{manifest.node_type}</td>
                <td className="py-2 pr-4" data-label="Category">
                  <Badge>{manifest.category}</Badge>
                </td>
                <td className="py-2 text-slate-400" data-label="Version">{manifest.version}</td>
              </tr>
            ))}
          </tbody>
        </table>
      )}
    </SectionCard>
  )
}

function PluginsSection() {
  const [plugins, setPlugins] = useState<Plugin[]>([])
  const [loading, setLoading] = useState(true)
  const [error, setError] = useState<string | null>(null)

  useEffect(() => {
    let cancelled = false
    async function load() {
      setLoading(true)
      setError(null)
      try {
        const loaded = await api.listPlugins()
        if (!cancelled) {
          setPlugins(loaded)
        }
      } catch (err) {
        if (!cancelled) {
          setError(err instanceof ApiError ? err.message : 'failed to load plugins')
        }
      } finally {
        if (!cancelled) {
          setLoading(false)
        }
      }
    }
    void load()
    return () => {
      cancelled = true
    }
  }, [])

  return (
    <SectionCard title="Plugins">
      {error !== null && (
        <div className="mb-4">
          <ErrorBanner message={error} />
        </div>
      )}
      {loading ? (
        <div className="flex justify-center py-8">
          <Spinner />
        </div>
      ) : plugins.length === 0 ? (
        <EmptyState title="No plugins discovered" />
      ) : (
        <table className="responsive-table w-full text-left text-sm">
          <thead>
            <tr className="border-b border-slate-800 text-xs uppercase tracking-wide text-slate-400">
              <th className="py-2 pr-4 font-medium">Capability</th>
              <th className="py-2 pr-4 font-medium">Status</th>
              <th className="py-2 pr-4 font-medium">Restarts</th>
              <th className="py-2 font-medium">Last error</th>
            </tr>
          </thead>
          <tbody>
            {plugins.map((plugin) => (
              <tr key={plugin.plugin_id} className="border-b border-slate-800/60 last:border-0">
                <td className="py-2 pr-4 text-slate-200" data-label="Capability">
                  <div className="font-medium">{plugin.display_name}</div>
                  <div className="font-mono text-xs text-slate-500">{plugin.capability_id}</div>
                </td>
                <td className="py-2 pr-4" data-label="Status">
                  <Badge color={plugin.healthy ? 'green' : 'red'}>{plugin.status}</Badge>
                </td>
                <td className="py-2 pr-4 text-slate-400" data-label="Restarts">{plugin.restart_count}</td>
                <td className="py-2 text-rose-300" data-label="Last error">{plugin.error ?? ''}</td>
              </tr>
            ))}
          </tbody>
        </table>
      )}
    </SectionCard>
  )
}

export function SettingsPage() {
  const hasPermission = useAuth((state) => state.hasPermission)
  const canManageUsers = hasPermission('user.manage')
  const canReadAudit = hasPermission('audit.read')
  const canReadNodes = hasPermission('system.read')

  return (
    <div className="page-shell">
      <PageHeader eyebrow="Deployment administration" title="Settings" description="Account, access control, runtime registry, and audit history." />
      <div className="settings-grid">
        <AccountSection />
        {canReadNodes && <NodesSection />}
        {canReadNodes && <PluginsSection />}
        {canReadAudit && <AuditSection />}
        {canManageUsers && <UsersSection />}
      </div>
    </div>
  )
}
