import { useEffect, useRef, useState } from 'react'
import { Link, useParams } from 'react-router-dom'

import { api, ApiError, streamExecution } from '../api/client'
import type { ExecutionEvent, ExecutionRead, ExecutionSnapshot } from '../api/types'
import { Badge, Card, ErrorBanner, Spinner } from '../components/ui'
import { formatTimestamp, statusColor, statusLabel } from '../lib/status'
import { useAuth } from '../store/auth'

interface LogEntry {
  kind: string
  timestamp: string
  node_id: string | null
  attempt: number | null
  error: ExecutionEvent['error']
  output: unknown
}

type ConnectionState = 'connecting' | 'connected' | 'closed'

export function ExecutionViewerPage() {
  const { executionId } = useParams<{ executionId: string }>()
  const token = useAuth((state) => state.token)
  const [execution, setExecution] = useState<ExecutionRead | null>(null)
  const [snapshot, setSnapshot] = useState<ExecutionSnapshot | null>(null)
  const [log, setLog] = useState<LogEntry[]>([])
  const [error, setError] = useState<string | null>(null)
  const [streamError, setStreamError] = useState<string | null>(null)
  const [connection, setConnection] = useState<ConnectionState>('connecting')
  const logRef = useRef<HTMLDivElement>(null)

  useEffect(() => {
    if (executionId === undefined) {
      return
    }
    const id = executionId
    let cancelled = false
    async function load() {
      setError(null)
      try {
        const loaded = await api.getExecution(id)
        if (!cancelled) {
          setExecution(loaded)
          setSnapshot({
            execution_id: loaded.execution_id,
            workflow_id: loaded.workflow_id,
            status: loaded.status,
            started_at: loaded.started_at,
            finished_at: loaded.finished_at,
            error: loaded.error,
          })
        }
      } catch (err) {
        if (!cancelled) {
          setError(err instanceof ApiError ? err.message : 'failed to load execution')
        }
      }
    }
    void load()
    return () => {
      cancelled = true
    }
  }, [executionId])

  useEffect(() => {
    if (executionId === undefined || token === null) {
      return
    }
    const id = executionId
    setConnection('connecting')
    setStreamError(null)
    setLog([])
    const dispose = streamExecution(
      id,
      token,
      (frame) => {
        if (frame.type === 'snapshot') {
          setSnapshot(frame.state)
          setConnection('connected')
        } else if (frame.type === 'event') {
          setLog((entries) => [
            ...entries,
            {
              kind: frame.event.kind,
              timestamp: frame.event.timestamp,
              node_id: frame.event.node_id,
              attempt: frame.event.attempt,
              error: frame.event.error,
              output: frame.event.output,
            },
          ])
        } else {
          setStreamError(frame.message)
        }
      },
      (code) => {
        setConnection('closed')
        if (code === 1008) {
          setStreamError('stream closed: not authorized')
        }
      },
    )
    return () => dispose()
  }, [executionId, token])

  useEffect(() => {
    logRef.current?.scrollTo({ top: logRef.current.scrollHeight })
  }, [log.length])

  if (error !== null) {
    return (
      <div className="p-8">
        <ErrorBanner message={error} />
        <Link to="/executions" className="mt-4 inline-block text-sm text-indigo-400 hover:text-indigo-300">
          Back to executions
        </Link>
      </div>
    )
  }

  const status = snapshot?.status ?? execution?.status ?? 'unknown'
  const terminal = snapshot?.status === 'succeeded' || snapshot?.status === 'failed' || snapshot?.status === 'cancelled'

  return (
    <div className="p-8">
      <div className="mb-6">
        <Link to="/executions" className="text-sm text-slate-400 hover:text-slate-200">
          Executions
        </Link>
        <h1 className="mt-1 text-xl font-semibold">Execution viewer</h1>
      </div>

      {execution === null ? (
        <div className="flex justify-center py-16">
          <Spinner />
        </div>
      ) : (
        <div className="flex flex-col gap-6">
          <div className="flex flex-wrap items-center gap-4">
            <Badge color={statusColor(status)}>{statusLabel(status)}</Badge>
            <span className="font-mono text-xs text-slate-400">{execution.execution_id}</span>
            <Link
              to={`/workflows/${execution.workflow_id}`}
              className="font-mono text-xs text-indigo-300 hover:text-indigo-200"
            >
              workflow {execution.workflow_id.slice(0, 8)}
            </Link>
            {connection === 'connected' ? (
              <Badge color="amber">live</Badge>
            ) : connection === 'connecting' ? (
              <Badge>connecting…</Badge>
            ) : (
              <Badge>stream closed</Badge>
            )}
          </div>

          <div className="grid grid-cols-2 gap-4 sm:grid-cols-3">
            <Card className="px-4 py-3">
              <p className="text-xs text-slate-500">Started</p>
              <p className="text-sm text-slate-200">{formatTimestamp(execution.started_at)}</p>
            </Card>
            <Card className="px-4 py-3">
              <p className="text-xs text-slate-500">Finished</p>
              <p className="text-sm text-slate-200">
                {formatTimestamp(snapshot?.finished_at ?? execution.finished_at)}
              </p>
            </Card>
            <Card className="px-4 py-3">
              <p className="text-xs text-slate-500">Status</p>
              <p className="text-sm text-slate-200">{statusLabel(status)}</p>
            </Card>
          </div>

          {execution.error !== null && !terminal && (
            <ErrorBanner message={execution.error.message} />
          )}
          {streamError !== null && <ErrorBanner message={streamError} />}

          <Card>
            <div className="border-b border-slate-800 px-4 py-3">
              <h2 className="text-sm font-medium">Event log</h2>
            </div>
            <div ref={logRef} className="max-h-96 overflow-y-auto px-4 py-3 font-mono text-xs">
              {log.length === 0 ? (
                <p className="py-8 text-center text-slate-500">
                  {terminal ? 'No events recorded.' : 'Waiting for events…'}
                </p>
              ) : (
                <ul className="flex flex-col gap-2">
                  {log.map((entry, index) => (
                    <li key={index} className="flex flex-col gap-1">
                      <div className="flex items-center gap-2 text-slate-400">
                        <span>{new Date(entry.timestamp).toLocaleTimeString()}</span>
                        <span className="text-indigo-300">{entry.kind}</span>
                        {entry.node_id !== null && <span className="text-slate-500">node {entry.node_id}</span>}
                        {entry.attempt !== null && <span className="text-slate-500">attempt {entry.attempt}</span>}
                      </div>
                      {entry.error !== null && (
                        <p className="text-rose-300">{entry.error.message}</p>
                      )}
                      {entry.output !== undefined && entry.output !== null && (
                        <div className="rounded-md border border-slate-800 bg-slate-950 px-3 py-2">
                          <p className="mb-1 text-[10px] font-semibold uppercase tracking-wide text-indigo-400">
                            output
                          </p>
                          <pre className="whitespace-pre-wrap text-slate-300">
                            {JSON.stringify(entry.output, null, 2)}
                          </pre>
                        </div>
                      )}
                    </li>
                  ))}
                </ul>
              )}
            </div>
          </Card>
        </div>
      )}
    </div>
  )
}
