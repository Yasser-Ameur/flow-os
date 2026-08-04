import { useEffect } from 'react'
import { Link } from 'react-router-dom'

import { Badge, Button, Card, EmptyState, ErrorBanner, Spinner } from '../components/ui'
import { formatTimestamp, statusColor, statusLabel } from '../lib/status'
import { useExecutions } from '../store/executions'

export function ExecutionsPage() {
  const executions = useExecutions((state) => state.executions)
  const loading = useExecutions((state) => state.loading)
  const error = useExecutions((state) => state.error)
  const load = useExecutions((state) => state.load)

  useEffect(() => {
    void load()
  }, [load])

  return (
    <div className="p-8">
      <div className="mb-6 flex items-center justify-between">
        <div>
          <h1 className="text-xl font-semibold">Executions</h1>
          <p className="text-sm text-slate-400">Runs triggered against your workflows.</p>
        </div>
        <Button variant="secondary" onClick={() => void load()} disabled={loading}>
          {loading ? <Spinner /> : 'Refresh'}
        </Button>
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
          <table className="w-full text-left text-sm">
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
              {executions.map((execution) => (
                <tr key={execution.execution_id} className="border-b border-slate-800/60 last:border-0">
                  <td className="px-4 py-3">
                    <Badge color={statusColor(execution.status)}>{statusLabel(execution.status)}</Badge>
                  </td>
                  <td className="px-4 py-3">
                    <Link
                      to={`/executions/${execution.execution_id}`}
                      className="font-mono text-xs text-indigo-300 hover:text-indigo-200"
                    >
                      {execution.execution_id.slice(0, 8)}
                    </Link>
                  </td>
                  <td className="px-4 py-3 font-mono text-xs text-slate-400">
                    {execution.workflow_id.slice(0, 8)}
                  </td>
                  <td className="px-4 py-3 text-slate-400">{formatTimestamp(execution.started_at)}</td>
                  <td className="px-4 py-3 text-slate-400">{formatTimestamp(execution.finished_at)}</td>
                  <td className="max-w-xs truncate px-4 py-3 text-rose-300">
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
