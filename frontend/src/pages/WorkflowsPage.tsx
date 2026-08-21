import { useEffect, useMemo, useState } from 'react'
import type { FormEvent } from 'react'
import { Link, useNavigate } from 'react-router-dom'

import { api, ApiError } from '../api/client'
import type { RunRead, WorkflowSummary } from '../api/types'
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
  Spinner,
} from '../components/ui'
import { Icon } from '../components/icons'
import { useAuth } from '../store/auth'
import { useWorkflows } from '../store/workflows'
import { RunWorkflowDialog } from '../components/editor/RunWorkflowDialog'

function CreateWorkflowDialog({
  onCreated,
  onClose,
}: {
  onCreated: (name: string) => void
  onClose: () => void
}) {
  const create = useWorkflows((state) => state.create)
  const [name, setName] = useState('')
  const [description, setDescription] = useState('')
  const [error, setError] = useState<string | null>(null)
  const [busy, setBusy] = useState(false)

  async function onSubmit(event: FormEvent) {
    event.preventDefault()
    setError(null)
    setBusy(true)
    try {
      const trimmed = name.trim()
      if (!trimmed) {
        setError('name is required')
        setBusy(false)
        return
      }
      const workflow = await create(trimmed, description.trim() || undefined)
      onCreated(workflow.id)
    } catch (err) {
      if (err instanceof ApiError) {
        setError(err.message)
      } else {
        setError('failed to create workflow')
      }
      setBusy(false)
    }
  }

  return (
    <Modal title="New workflow" onClose={onClose}>
      <form onSubmit={onSubmit} className="flex flex-col gap-4">
        <Input label="Name" value={name} onChange={(event) => setName(event.target.value)} required autoFocus />
        <label className="block">
          <span className="mb-1 block text-xs font-medium text-slate-400">Description</span>
          <textarea
            value={description}
            onChange={(event) => setDescription(event.target.value)}
            rows={3}
            className="w-full rounded-md border border-slate-700 bg-slate-900 px-3 py-1.5 text-sm text-slate-100 outline-none placeholder:text-slate-500 focus:border-indigo-500"
          />
        </label>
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

export function WorkflowsPage() {
  const workflows = useWorkflows((state) => state.workflows)
  const loading = useWorkflows((state) => state.loading)
  const error = useWorkflows((state) => state.error)
  const load = useWorkflows((state) => state.load)
  const remove = useWorkflows((state) => state.remove)
  const hasPermission = useAuth((state) => state.hasPermission)
  const navigate = useNavigate()
  const [showCreate, setShowCreate] = useState(false)
  const [actionError, setActionError] = useState<string | null>(null)
  const [runTarget, setRunTarget] = useState<WorkflowSummary | null>(null)
  const [deleteTarget, setDeleteTarget] = useState<WorkflowSummary | null>(null)
  const [deleting, setDeleting] = useState(false)
  const [query, setQuery] = useState('')

  useEffect(() => {
    void load()
  }, [load])

  async function onRunWorkflow(payload: Record<string, unknown>) {
    if (runTarget === null) {
      return
    }
    setActionError(null)
    try {
      const run: RunRead = await api.triggerRun(runTarget.id, payload)
      setRunTarget(null)
      navigate(`/executions/${run.execution_id}`)
    } catch (err) {
      setActionError(err instanceof ApiError ? err.message : 'failed to trigger run')
    }
  }

  async function onDelete(workflowId: string) {
    setActionError(null)
    setDeleting(true)
    try {
      await remove(workflowId)
      setDeleteTarget(null)
    } catch (err) {
      setActionError(err instanceof ApiError ? err.message : 'failed to delete workflow')
    } finally {
      setDeleting(false)
    }
  }

  const canWrite = hasPermission('workflow.write')
  const canExecute = hasPermission('workflow.execute')
  const canDelete = hasPermission('workflow.delete')
  const visibleWorkflows = useMemo(() => {
    const normalized = query.trim().toLowerCase()
    return normalized === '' ? workflows : workflows.filter((workflow) => workflow.name.toLowerCase().includes(normalized))
  }, [query, workflows])

  return (
    <div className="page-shell">
      <PageHeader
        eyebrow="Automation registry"
        title="Workflows"
        description="Compose, version, and operate automations on this deployment."
        actions={
          <>
          <Button variant="secondary" onClick={() => void load()} disabled={loading}>
            {loading ? <Spinner label="Refreshing workflows" /> : <><Icon name="refresh" size={14} /> Refresh</>}
          </Button>
          {canWrite && <Button onClick={() => setShowCreate(true)}><Icon name="plus" size={14} /> New workflow</Button>}
          </>
        }
      />

      <div className="metric-strip" aria-label="Workflow summary">
        <div className="metric-item"><span className="metric-label">Registered</span><span className="metric-value">{workflows.length}<small className="metric-note">workflows</small></span></div>
        <div className="metric-item"><span className="metric-label">Hosting</span><span className="metric-value">Self-hosted</span></div>
        <div className="metric-item"><span className="metric-label">Access</span><span className="metric-value">{canWrite ? 'Editor' : 'Read only'}</span></div>
        <div className="metric-item"><span className="metric-label">Visible</span><span className="metric-value">{visibleWorkflows.length}<small className="metric-note">matching</small></span></div>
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

      {workflows.length === 0 && !loading && error === null ? (
        <EmptyState
          title="No workflows yet"
          hint={canWrite ? 'Create your first workflow to get started.' : undefined}
        />
      ) : (
        <Card>
          <div className="section-heading">
            <div className="node-search" style={{ margin: 0, width: 240 }}>
              <Icon name="search" size={14} />
              <input value={query} onChange={(event) => setQuery(event.target.value)} placeholder="Find a workflow…" aria-label="Search workflows" />
            </div>
            <span className="metric-note">{visibleWorkflows.length} shown</span>
          </div>
          <table className="responsive-table w-full text-left text-sm">
            <thead>
              <tr className="border-b border-slate-800 text-xs uppercase tracking-wide text-slate-400">
                <th className="px-4 py-3 font-medium">Name</th>
                <th className="px-4 py-3 font-medium">Version</th>
                <th className="px-4 py-3 text-right font-medium">Actions</th>
              </tr>
            </thead>
            <tbody>
              {visibleWorkflows.map((workflow) => (
                <tr key={workflow.id} className="border-b border-slate-800/60 last:border-0">
                  <td className="px-4 py-3" data-label="Workflow">
                    <Link
                      to={`/workflows/${workflow.id}`}
                      className="table-link"
                    >
                      <span className="table-primary">{workflow.name}</span>
                      <span className="table-secondary mono">{workflow.id.slice(0, 8)}</span>
                    </Link>
                  </td>
                  <td className="px-4 py-3" data-label="Version">
                    <Badge>v{workflow.version}</Badge>
                  </td>
                  <td className="px-4 py-3" data-label="Actions">
                    <div className="row-actions">
                      {canExecute && (
                        <Button variant="secondary" onClick={() => setRunTarget(workflow)}>
                          <Icon name="run" size={13} /> Run
                        </Button>
                      )}
                      {canWrite && (
                        <Button
                          variant="ghost"
                          onClick={() => navigate(`/workflows/${workflow.id}`)}
                        >
                          Edit
                        </Button>
                      )}
                      {canDelete && (
                        <Button variant="danger" onClick={() => setDeleteTarget(workflow)}>
                          Delete
                        </Button>
                      )}
                    </div>
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </Card>
      )}

      {showCreate && (
        <CreateWorkflowDialog
          onCreated={(id) => {
            setShowCreate(false)
            navigate(`/workflows/${id}`)
          }}
          onClose={() => setShowCreate(false)}
        />
      )}

      {runTarget !== null && (
        <RunWorkflowDialog
          workflowName={runTarget.name}
          onClose={() => setRunTarget(null)}
          onRun={onRunWorkflow}
        />
      )}

      {deleteTarget !== null && (
        <ConfirmDialog
          title="Delete workflow"
          description={`Delete “${deleteTarget.name}”? Its workflow definition will be removed from this deployment.`}
          confirmLabel="Delete workflow"
          busy={deleting}
          onClose={() => setDeleteTarget(null)}
          onConfirm={() => void onDelete(deleteTarget.id)}
        />
      )}
    </div>
  )
}
