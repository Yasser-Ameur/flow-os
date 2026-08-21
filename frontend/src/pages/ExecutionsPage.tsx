import { useEffect, useMemo, useState } from 'react'
import { Link } from 'react-router-dom'

import { Badge, Button, Card, EmptyState, ErrorBanner, PageHeader, Select, Spinner } from '../components/ui'
import { Icon } from '../components/icons'
import { formatTimestamp, statusColor, statusLabel } from '../lib/status'
import { useExecutions } from '../store/executions'

export function ExecutionsPage() {
  const executions = useExecutions((state) => state.executions)
  const loading = useExecutions((state) => state.loading)
  const error = useExecutions((state) => state.error)
  const load = useExecutions((state) => state.load)
  const [statusFilter, setStatusFilter] = useState('all')

  useEffect(() => {
    void load()
  }, [load])

  const visibleExecutions = useMemo(
    () => statusFilter === 'all' ? executions : executions.filter((execution) => execution.status === statusFilter),
    [executions, statusFilter],
  )
  const activeCount = executions.filter((execution) => ['queued', 'running'].includes(execution.status)).length
  const failedCount = executions.filter((execution) => execution.status === 'failed').length

  return (
    <div className="page-shell">
      <PageHeader eyebrow="Runtime telemetry" title="Executions" description="Follow every workflow run from dispatch to terminal state." actions={
        <Button variant="secondary" onClick={() => void load()} disabled={loading}>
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

      {executions.length === 0 && !loading && error === null ? (
        <EmptyState title="No executions yet" hint="Trigger a workflow from the workflow list." />
      ) : (
        <Card>
          <div className="section-heading">
            <h2>Run history</h2>
            <div style={{ width: 150 }}><Select value={statusFilter} onChange={(event) => setStatusFilter(event.target.value)} aria-label="Filter by status"><option value="all">All statuses</option><option value="queued">Queued</option><option value="running">Running</option><option value="succeeded">Succeeded</option><option value="failed">Failed</option><option value="cancelled">Cancelled</option></Select></div>
          </div>
          <table className="responsive-table w-full text-left text-sm">
            <thead>
              <tr className="border-b border-slate-800 text-xs uppercase tracking-wide text-slate-400">
                <th className="px-4 py-3 font-medium">Status</th>
                <th className="px-4 py-3 font-medium">Execution</th>
                <th className="px-4 py-3 font-medium">Workflow</th>
                <th className="px-4 py-3 font-medium">Started</th>
                <th className="px-4 py-3 font-medium">Finished</th>
                <th className="px-4 py-3 font-medium">Error</th>
              </tr>
            </thead>
            <tbody>
              {visibleExecutions.map((execution) => (
                <tr key={execution.execution_id} className="border-b border-slate-800/60 last:border-0">
                  <td className="px-4 py-3" data-label="Status">
                    <Badge color={statusColor(execution.status)}>{statusLabel(execution.status)}</Badge>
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
                  <td className="px-4 py-3 text-slate-400" data-label="Started">{formatTimestamp(execution.started_at)}</td>
                  <td className="px-4 py-3 text-slate-400" data-label="Finished">{formatTimestamp(execution.finished_at)}</td>
                  <td className="max-w-xs truncate px-4 py-3 text-rose-300" data-label="Error">
                    {execution.error?.message ?? ''}
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </Card>
      )}
    </div>
  )
}
