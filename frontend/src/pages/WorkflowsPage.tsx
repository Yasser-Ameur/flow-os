import { useEffect, useState } from 'react'
import type { FormEvent } from 'react'
import { Link, useNavigate } from 'react-router-dom'

import { api, ApiError } from '../api/client'
import type { RunRead, WorkflowSummary } from '../api/types'
import {
  Badge,
  Button,
  Card,
  EmptyState,
  ErrorBanner,
  Input,
  Modal,
  Spinner,
} from '../components/ui'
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

  async function onDelete(workflowId: string, name: string) {
    setActionError(null)
    if (!window.confirm(`Delete workflow "${name}"? This cannot be undone.`)) {
      return
    }
    try {
      await remove(workflowId)
    } catch (err) {
      setActionError(err instanceof ApiError ? err.message : 'failed to delete workflow')
    }
  }

  const canWrite = hasPermission('workflow.write')
  const canExecute = hasPermission('workflow.execute')
  const canDelete = hasPermission('workflow.delete')

  return (
    <div className="p-8">
      <div className="mb-6 flex items-center justify-between">
        <div>
          <h1 className="text-xl font-semibold">Workflows</h1>
          <p className="text-sm text-slate-400">Automations defined on this deployment.</p>
        </div>
        <div className="flex items-center gap-2">
          <Button variant="secondary" onClick={() => void load()} disabled={loading}>
            {loading ? <Spinner /> : 'Refresh'}
          </Button>
          {canWrite && <Button onClick={() => setShowCreate(true)}>New workflow</Button>}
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

      {workflows.length === 0 && !loading && error === null ? (
        <EmptyState
          title="No workflows yet"
          hint={canWrite ? 'Create your first workflow to get started.' : undefined}
        />
      ) : (
        <Card>
          <table className="w-full text-left text-sm">
            <thead>
              <tr className="border-b border-slate-800 text-xs uppercase tracking-wide text-slate-400">
                <th className="px-4 py-3 font-medium">Name</th>
                <th className="px-4 py-3 font-medium">Version</th>
                <th className="px-4 py-3 font-medium">Actions</th>
              </tr>
            </thead>
            <tbody>
              {workflows.map((workflow) => (
                <tr key={workflow.id} className="border-b border-slate-800/60 last:border-0">
                  <td className="px-4 py-3">
                    <Link
                      to={`/workflows/${workflow.id}`}
                      className="font-medium text-indigo-300 hover:text-indigo-200"
                    >
                      {workflow.name}
                    </Link>
                  </td>
                  <td className="px-4 py-3">
                    <Badge>v{workflow.version}</Badge>
                  </td>
                  <td className="px-4 py-3">
                    <div className="flex items-center gap-2">
                      {canExecute && (
                        <Button variant="secondary" onClick={() => setRunTarget(workflow)}>
                          Run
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
                        <Button variant="danger" onClick={() => void onDelete(workflow.id, workflow.name)}>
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
    </div>
  )
}
