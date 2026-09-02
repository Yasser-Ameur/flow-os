import { useEffect, useMemo, useState } from 'react'
import { Link } from 'react-router-dom'

import { api, ApiError } from '../api/client'
import { Badge, Button, Card, EmptyState, ErrorBanner, PageHeader, Select, Spinner } from '../components/ui'
import { ResumeExecutionDialog } from '../components/executions/ResumeExecutionDialog'
import { Icon } from '../components/icons'
import { getAvailableActions, isCancelRequested, triggerKindLabel } from '../lib/executionActions'
import { formatTimestamp, statusColor, statusLabel } from '../lib/status'
import { useExecutions } from '../store/executions'
import { useWorkflows } from '../store/workflows'

export function ExecutionsPage() {
  const executions = useExecutions((state) => state.executions)
  const loading = useExecutions((state) => state.loading)
  const error = useExecutions((state) => state.error)
  const load = useExecutions((state) => state.load)
  const workflows = useWorkflows((state) => state.workflows)
  const loadWorkflows = useWorkflows((state) => state.load)
  const [statusFilter, setStatusFilter] = useState('all')
  const [workflowFilter, setWorkflowFilter] = useState('all')
  const [actionError, setActionError] = useState<string | null>(null)
  const [busyExecutionId, setBusyExecutionId] = useState<string | null>(null)
  const [resumeTargetId, setResumeTargetId] = useState<string | null>(null)

  useEffect(() => {
    void loadWorkflows()
  }, [loadWorkflows])

  useEffect(() => {
    void load(workflowFilter === 'all' ? undefined : workflowFilter)
  }, [load, workflowFilter])

  const visibleExecutions = useMemo(
    () => statusFilter === 'all' ? executions : executions.filter((execution) => execution.status === statusFilter),
    [executions, statusFilter],
  )
  const activeCount = executions.filter((execution) => ['queued', 'running'].includes(execution.status)).length
  const failedCount = executions.filter((execution) => execution.status === 'failed').length

  async function onCancel(executionId: string) {
    setBusyExecutionId(executionId)
    setActionError(null)
    try {
      await api.cancelExecution(executionId)
      await load(workflowFilter === 'all' ? undefined : workflowFilter)
    } catch (err) {
      setActionError(err instanceof ApiError ? err.message : 'failed to cancel execution')
    } finally {
      setBusyExecutionId(null)
    }
  }

  async function onRetry(executionId: string, workflowId: string) {
    setBusyExecutionId(executionId)
    setActionError(null)
    try {
      await api.triggerRun(workflowId, {}, { resume_from: executionId })
      await load(workflowFilter === 'all' ? undefined : workflowFilter)
    } catch (err) {
      setActionError(err instanceof ApiError ? err.message : 'failed to retry from checkpoint')
    } finally {
      setBusyExecutionId(null)
    }
  }

  async function onResume(payload: Record<string, unknown>) {
    if (resumeTargetId === null) return
    await api.resumeExecution(resumeTargetId, payload)
    setResumeTargetId(null)
    await load(workflowFilter === 'all' ? undefined : workflowFilter)
  }

  return (
    <div className="page-shell">
      <PageHeader eyebrow="Runtime telemetry" title="Executions" description="Follow every workflow run from dispatch to terminal state." actions={
        <Button variant="secondary" onClick={() => void load(workflowFilter === 'all' ? undefined : workflowFilter)} disabled={loading}>
          {loading ? <Spinner label="Refreshing executions" /> : <><Icon name="refresh" size={14} /> Refresh</>}
        </Button>
      } />

      <div className="metric-strip" aria-label="Execution summary">
        <div className="metric-item"><span className="metric-label">Recent runs</span><span className="metric-value">{executions.length}</span></div>
        <div className="metric-item"><span className="metric-label">In flight</span><span className="metric-value">{activeCount}<small className="metric-note">active</small></span></div>
        <div className="metric-item"><span className="metric-label">Failed</span><span className="metric-value">{failedCount}<small className="metric-note">visible</small></span></div>
        <div className="metric-item"><span className="metric-label">Visible</span><span className="metric-value">{visibleExecutions.length}<small className="metric-note">matching</small></span></div>
      </div>

      {error !== null && (
        <div className="mb-4">
          <ErrorBanner message={error} />
        </div>
      )}
      {actionError !== null && (
        <div className="mb-4">
          <ErrorBanner message={actionError} />
        </div>
      )}

      {executions.length === 0 && !loading && error === null ? (
        <EmptyState title="No executions yet" hint="Trigger a workflow from the workflow list." />
      ) : (
        <Card>
          <div className="section-heading">
            <h2>Run history</h2>
            <div className="flex gap-2">
              <div style={{ width: 200 }}>
                <Select value={workflowFilter} onChange={(event) => setWorkflowFilter(event.target.value)} aria-label="Filter by workflow">
                  <option value="all">All workflows</option>
                  {workflows.map((workflow) => <option key={workflow.id} value={workflow.id}>{workflow.name}</option>)}
                </Select>
              </div>
              <div style={{ width: 150 }}><Select value={statusFilter} onChange={(event) => setStatusFilter(event.target.value)} aria-label="Filter by status"><option value="all">All statuses</option><option value="queued">Queued</option><option value="running">Running</option><option value="paused">Paused</option><option value="succeeded">Succeeded</option><option value="failed">Failed</option><option value="cancelled">Cancelled</option></Select></div>
            </div>
          </div>
          <table className="responsive-table w-full text-left text-sm">
            <thead>
              <tr className="border-b border-slate-800 text-xs uppercase tracking-wide text-slate-400">
                <th className="px-4 py-3 font-medium">Status</th>
                <th className="px-4 py-3 font-medium">Execution</th>
                <th className="px-4 py-3 font-medium">Workflow</th>
                <th className="px-4 py-3 font-medium">Trigger</th>
                <th className="px-4 py-3 font-medium">Started</th>
                <th className="px-4 py-3 font-medium">Finished</th>
                <th className="px-4 py-3 font-medium">Error</th>
                <th className="px-4 py-3 font-medium">Actions</th>
              </tr>
            </thead>
            <tbody>
              {visibleExecutions.map((execution) => {
                const actions = getAvailableActions(execution.status)
                const busy = busyExecutionId === execution.execution_id
                const cancelRequested = isCancelRequested(execution.status, execution.cancel_requested_at)
                return (
                  <tr key={execution.execution_id} className="border-b border-slate-800/60 last:border-0">
                    <td className="px-4 py-3" data-label="Status">
                      <div className="flex items-center gap-2">
                        <Badge color={statusColor(execution.status)}>{statusLabel(execution.status)}</Badge>
                        {cancelRequested && <Badge color="amber">Cancel requested</Badge>}
                      </div>
                    </td>
                    <td className="px-4 py-3" data-label="Execution">
                      <Link
                        to={`/executions/${execution.execution_id}`}
                        className="table-link mono"
                      >
                        {execution.execution_id.slice(0, 8)}
                      </Link>
                    </td>
                    <td className="px-4 py-3 font-mono text-xs text-slate-400" data-label="Workflow">
                      {execution.workflow_id.slice(0, 8)}
                    </td>
                    <td className="px-4 py-3 text-slate-400" data-label="Trigger">{triggerKindLabel(execution.trigger_kind)}</td>
                    <td className="px-4 py-3 text-slate-400" data-label="Started">{formatTimestamp(execution.started_at)}</td>
                    <td className="px-4 py-3 text-slate-400" data-label="Finished">{formatTimestamp(execution.finished_at)}</td>
                    <td className="max-w-xs truncate px-4 py-3 text-rose-300" data-label="Error">
                      {execution.error?.message ?? ''}
                    </td>
                    <td className="px-4 py-3" data-label="Actions">
                      <div className="flex gap-2">
                        {actions.includes('cancel') && (
                          <Button variant="danger" onClick={() => void onCancel(execution.execution_id)} disabled={busy || cancelRequested}>
                            {cancelRequested ? 'Cancel requested' : 'Cancel'}
                          </Button>
                        )}
                        {actions.includes('retry') && <Button variant="secondary" onClick={() => void onRetry(execution.execution_id, execution.workflow_id)} disabled={busy}>Retry</Button>}
                        {actions.includes('resume') && <Button onClick={() => setResumeTargetId(execution.execution_id)} disabled={busy}>Resume</Button>}
                      </div>
                    </td>
                  </tr>
                )
              })}
            </tbody>
          </table>
        </Card>
      )}

      {resumeTargetId !== null && (
        <ResumeExecutionDialog onClose={() => setResumeTargetId(null)} onResume={onResume} />
      )}
    </div>
  )
}
