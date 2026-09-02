import {
  Background,
  BackgroundVariant,
  Controls,
  MarkerType,
  ReactFlow,
} from '@xyflow/react'
import '@xyflow/react/dist/style.css'
import { BorderBeam } from 'border-beam'
import { useEffect, useMemo, useRef, useState } from 'react'
import { Link, useParams } from 'react-router-dom'

import { api, ApiError, streamExecution } from '../api/client'
import type { ExecutionEvent, ExecutionRead, ExecutionSnapshot, WorkflowRead } from '../api/types'
import { edgePresentation } from '../components/editor/edgeVisual'
import { nodeVisual } from '../components/editor/nodeVisual'
import { analyzePortBindings, semanticPorts, portHandle } from '../components/editor/ports'
import { WorkflowEdge } from '../components/editor/WorkflowEdge'
import { WorkflowNode } from '../components/editor/WorkflowNode'
import type { WorkflowFlowEdge, WorkflowFlowNode } from '../components/editor/WorkflowNode'
import { Icon } from '../components/icons'
import { Badge, Button, Card, ErrorBanner, PageHeader, Spinner } from '../components/ui'
import { ResumeExecutionDialog } from '../components/executions/ResumeExecutionDialog'
import { appendRuntimeEvent, buildRuntimeNodeSummaries, MAX_RUNTIME_EVENTS, normalizeDroppedCount, primaryRuntimeNode } from '../lib/executionRuntime'
import type { RuntimeNodeState, RuntimeNodeSummary } from '../lib/executionRuntime'
import { getAvailableActions, isCancelRequested } from '../lib/executionActions'
import { layoutWorkflow } from '../lib/layout'
import { buildResumeCurl, maskResumeToken, resumeDeadlineLocal } from '../lib/resumeAccess'
import { autoResumeMessage, readWaitMode } from '../lib/waitMode'
import { analyzeGraph } from '../lib/graphTopology'
import { safeSerialize } from '../lib/safeSerialize'
import { resolveExecutionWorkflow } from '../lib/executionWorkflow'
import { formatTimestamp, statusColor, statusLabel } from '../lib/status'
import { useAuth } from '../store/auth'

type ConnectionState = 'connecting' | 'connected' | 'closed'
type WorkflowEvidenceSource = 'snapshot' | 'legacy-current'
const EXECUTION_NODE_TYPES = { workflow: WorkflowNode }
const EXECUTION_EDGE_TYPES = { workflow: WorkflowEdge }

function runtimeBadgeColor(state: RuntimeNodeState): string {
  if (state === 'success') return 'green'
  if (state === 'running') return 'amber'
  if (state === 'error') return 'red'
  if (state === 'waiting') return 'indigo'
  return 'slate'
}

function NodeEvidence({ summary }: { summary: RuntimeNodeSummary | undefined }) {
  if (summary === undefined) {
    return (
      <div className="execution-node-empty">
        <span className="inspector-empty-icon" aria-hidden="true">↖</span>
        <p>Select a node to inspect its runtime evidence.</p>
      </div>
    )
  }

  return (
    <div className="execution-node-evidence">
      <div className="execution-node-heading">
        <div><p className="eyebrow">Selected node</p><h3>{summary.nodeName}</h3></div>
        <Badge color={runtimeBadgeColor(summary.state)}>{summary.label}</Badge>
      </div>
      <p className="mono execution-node-id">{summary.nodeId}</p>

      {summary.latestError !== null && (
        <div className="node-evidence-error" role="alert">
          <strong>{summary.latestError.kind}</strong>
          <p>{summary.latestError.message}</p>
        </div>
      )}

      {summary.latestOutput !== undefined && (
        <div className="node-evidence-output">
          <p className="eyebrow">Latest output</p>
          <pre>{safeSerialize(summary.latestOutput)}</pre>
        </div>
      )}

      <div className="node-event-list">
        <p className="eyebrow">Node events · {summary.events.length}</p>
        {summary.events.length === 0 ? (
          <p className="execution-node-muted">No scoped events were observed for this node.</p>
        ) : summary.events.map((event, index) => (
          <div className="node-event-item" key={`${event.timestamp}-${event.kind}-${index}`}>
            <span className="node-event-mark" data-kind={event.kind} />
            <div><strong>{event.kind}</strong><span>{new Date(event.timestamp).toLocaleTimeString()}{event.attempt !== null ? ` · attempt ${event.attempt}` : ''}</span></div>
          </div>
        ))}
      </div>
    </div>
  )
}

export function ExecutionViewerPage() {
  const { executionId } = useParams<{ executionId: string }>()
  const token = useAuth((state) => state.token)
  const [execution, setExecution] = useState<ExecutionRead | null>(null)
  const [workflow, setWorkflow] = useState<WorkflowRead | null>(null)
  const [workflowSource, setWorkflowSource] = useState<WorkflowEvidenceSource | null>(null)
  const [manifests, setManifests] = useState<Awaited<ReturnType<typeof api.listNodes>>>([])
  const [snapshot, setSnapshot] = useState<ExecutionSnapshot | null>(null)
  const [log, setLog] = useState<ExecutionEvent[]>([])
  const [receivedEventCount, setReceivedEventCount] = useState(0)
  const [selectedNodeId, setSelectedNodeId] = useState<string | null>(null)
  const [error, setError] = useState<string | null>(null)
  const [streamError, setStreamError] = useState<string | null>(null)
  const [streamGap, setStreamGap] = useState(0)
  const [streamGeneration, setStreamGeneration] = useState(0)
  const [connection, setConnection] = useState<ConnectionState>('connecting')
  const [actionBusy, setActionBusy] = useState(false)
  const [actionError, setActionError] = useState<string | null>(null)
  const [resumeOpen, setResumeOpen] = useState(false)
  const [tokenRevealed, setTokenRevealed] = useState(false)
  const [copiedField, setCopiedField] = useState<'url' | 'token' | 'curl' | null>(null)
  const [childExecutions, setChildExecutions] = useState<ExecutionRead[]>([])
  const logRef = useRef<HTMLDivElement>(null)

  useEffect(() => {
    if (executionId === undefined) return
    const id = executionId
    let cancelled = false
    async function load() {
      setError(null)
      try {
        const [loadedExecution, registry] = await Promise.all([
          api.getExecution(id),
          api.listNodes().catch(() => []),
        ])
        const persisted = resolveExecutionWorkflow(loadedExecution, null)
        const evidence = persisted ?? resolveExecutionWorkflow(
          loadedExecution,
          await api.getWorkflow(loadedExecution.workflow_id),
        )
        if (evidence === null) throw new ApiError(404, 'workflow definition unavailable')
        if (cancelled) return
        setExecution(loadedExecution)
        setWorkflow(evidence.workflow)
        setWorkflowSource(evidence.source)
        setManifests(registry)
        setSnapshot({
          execution_id: loadedExecution.execution_id,
          workflow_id: loadedExecution.workflow_id,
          status: loadedExecution.status,
          started_at: loadedExecution.started_at,
          finished_at: loadedExecution.finished_at,
          error: loadedExecution.error,
        })
      } catch (err) {
        if (!cancelled) setError(err instanceof ApiError ? err.message : 'failed to load execution')
      }
    }
    void load()
    return () => { cancelled = true }
  }, [executionId])

  useEffect(() => {
    if (executionId === undefined) return
    let cancelled = false
    api.listExecutions(undefined, executionId)
      .then((children) => { if (!cancelled) setChildExecutions(children) })
      .catch(() => { if (!cancelled) setChildExecutions([]) })
    return () => { cancelled = true }
  }, [executionId])

  useEffect(() => {
    if (executionId === undefined || token === null) return
    setConnection('connecting')
    setStreamError(null)
    setStreamGap(0)
    setLog([])
    setReceivedEventCount(0)
    const dispose = streamExecution(
      executionId,
      token,
      (frame) => {
        if (frame.type === 'snapshot') {
          setSnapshot(frame.state)
          setConnection('connected')
        } else if (frame.type === 'event') {
          setLog((events) => appendRuntimeEvent(events, frame.event))
          setReceivedEventCount((count) => count + 1)
        } else if (frame.type === 'gap') {
          setStreamGap((count) => count + normalizeDroppedCount(frame.dropped))
        } else {
          setStreamError(frame.message)
        }
      },
      (code) => {
        setConnection('closed')
        if (code === 1008) setStreamError('stream closed: not authorized')
      },
    )
    return () => dispose()
  }, [executionId, streamGeneration, token])

  useEffect(() => {
    logRef.current?.scrollTo({ top: logRef.current.scrollHeight })
  }, [log.length])

  const summaries = useMemo(
    () => buildRuntimeNodeSummaries(workflow?.nodes ?? [], log, snapshot?.error ?? null),
    [log, snapshot?.error, workflow?.nodes],
  )
  const primary = useMemo(() => primaryRuntimeNode(summaries), [summaries])
  // The waiting node's own config decides whether the paused panel below
  // shows a self-resume message: only 'interval'/'at' resume on their own.
  const waitingNodeConfig = useMemo(() => {
    if (workflow === null || primary === undefined) return null
    return workflow.nodes.find((node) => node.id === primary.nodeId)?.config ?? null
  }, [workflow, primary])
  const waitAutoResumeMessage = useMemo(() => {
    if (waitingNodeConfig === null) return null
    return autoResumeMessage(readWaitMode(waitingNodeConfig), execution?.resume_deadline ?? null)
  }, [waitingNodeConfig, execution?.resume_deadline])

  useEffect(() => {
    if (primary === undefined) return
    setSelectedNodeId((current) => current ?? primary.nodeId)
  }, [primary])

  const selectedSummary = summaries.find((summary) => summary.nodeId === selectedNodeId)
  const summaryById = useMemo(() => new Map(summaries.map((summary) => [summary.nodeId, summary])), [summaries])
  const nodeNameById = useMemo(() => new Map((workflow?.nodes ?? []).map((node) => [node.id, node.name])), [workflow?.nodes])
  const topology = useMemo(
    () => analyzeGraph((workflow?.nodes ?? []).map((node) => node.id), workflow?.edges ?? []),
    [workflow],
  )
  const portBindings = useMemo(
    () => analyzePortBindings(workflow?.nodes ?? [], workflow?.edges ?? [], manifests),
    [manifests, workflow],
  )
  const edgeById = useMemo(() => new Map((workflow?.edges ?? []).map((edge) => [edge.id, edge])), [workflow?.edges])

  const flowNodes = useMemo<WorkflowFlowNode[]>(() => {
    if (workflow === null) return []
    const positions = layoutWorkflow(workflow.nodes, workflow.edges)
    return workflow.nodes.map((node) => {
      const runtime = summaryById.get(node.id)
      const manifest = manifests.find((candidate) => candidate.node_type === node.node_type)
      const invalidInputPorts = portBindings.invalidInputs.get(node.id) ?? []
      const invalidOutputPorts = portBindings.invalidOutputs.get(node.id) ?? []
      return {
        id: node.id,
        type: 'workflow',
        position: positions[node.id] ?? { x: 0, y: 0 },
        selected: node.id === selectedNodeId,
        data: {
          label: node.name,
          nodeType: node.node_type,
          config: node.config,
          inputPorts: [...new Set([...semanticPorts(manifest, 'input'), ...invalidInputPorts])],
          outputPorts: [...new Set([...semanticPorts(manifest, 'output'), ...invalidOutputPorts])],
          invalidInputPorts,
          invalidOutputPorts,
          inboundCount: topology.inboundCount.get(node.id) ?? 0,
          joinPolicy: node.join_policy ?? 'all',
          joinThreshold: node.join_threshold ?? null,
          statusKind: 'runtime',
          state: runtime?.state ?? 'neutral',
          stateLabel: runtime?.label ?? 'Not observed',
          tone: nodeVisual(node.node_type).tone,
        },
      }
    })
  }, [manifests, portBindings.invalidInputs, portBindings.invalidOutputs, selectedNodeId, summaryById, topology.inboundCount, workflow])

  const flowEdges = useMemo<WorkflowFlowEdge[]>(() => (workflow?.edges ?? []).map((edge) => {
    const sourceNode = workflow?.nodes.find((node) => node.id === edge.source)
    const targetNode = workflow?.nodes.find((node) => node.id === edge.target)
    const sourceManifest = manifests.find((candidate) => candidate.node_type === sourceNode?.node_type)
    const targetManifest = manifests.find((candidate) => candidate.node_type === targetNode?.node_type)
    const outputs = semanticPorts(sourceManifest, 'output')
    const inputs = semanticPorts(targetManifest, 'input')
    const sourcePort = edge.data_key == null
      ? outputs[0] ?? 'output'
      : outputs.includes(edge.data_key) ? edge.data_key : outputs.includes('*') ? '*' : edge.data_key
    const targetPort = edge.input_key == null
      ? inputs[0] ?? 'input'
      : inputs.includes(edge.input_key) ? edge.input_key : inputs.includes('*') ? '*' : edge.input_key
    const edgeEvents = log.filter((event) => event.edge_id === edge.id)
    const latest = edgeEvents.at(-1)
    const routeSkipped = latest?.route_taken === false
    const sourceState = summaryById.get(edge.source)?.state
    const targetState = summaryById.get(edge.target)?.state
    const runtimeState = routeSkipped
      ? 'skipped'
      : latest?.error != null
        ? 'error'
        : latest !== undefined
          ? 'observed'
          : sourceState === 'success' && targetState === 'running'
            ? 'active'
            : portBindings.issues.some((issue) => issue.edgeId === edge.id) ? 'error' : 'idle'
    const data = {
      condition: edge.condition,
      data_key: edge.data_key,
      input_key: edge.input_key ?? null,
      aggregation: edge.aggregation ?? null,
      loop: edge.loop ?? null,
      runtimeState,
    } as const
    const base = edgePresentation(data) ?? `${sourcePort} → ${edge.input_key ?? `inputs.${edge.source}`}`
    return {
      id: edge.id,
      source: edge.source,
      target: edge.target,
      sourceHandle: portHandle('output', sourcePort),
      targetHandle: portHandle('input', targetPort),
      type: 'workflow',
      markerEnd: { type: MarkerType.ArrowClosed, width: 14, height: 14 },
      data: {
        ...data,
        presentation: latest?.iteration != null
          ? `${base} · iteration ${latest.iteration}${latest.max_iterations != null ? `/${latest.max_iterations}` : ''}`
          : base,
      },
    }
  }), [log, manifests, portBindings.issues, summaryById, workflow])

  async function onCancel() {
    if (execution === null) return
    setActionBusy(true)
    setActionError(null)
    try {
      await api.cancelExecution(execution.execution_id)
    } catch (err) {
      setActionError(err instanceof ApiError ? err.message : 'failed to cancel execution')
    } finally {
      setActionBusy(false)
    }
  }

  async function onRetry() {
    if (execution === null) return
    setActionBusy(true)
    setActionError(null)
    try {
      await api.triggerRun(execution.workflow_id, {}, { resume_from: execution.execution_id })
    } catch (err) {
      setActionError(err instanceof ApiError ? err.message : 'failed to retry from checkpoint')
    } finally {
      setActionBusy(false)
    }
  }

  async function onResume(payload: Record<string, unknown>) {
    if (execution === null) return
    await api.resumeExecution(execution.execution_id, payload)
    setResumeOpen(false)
  }

  async function copyResumeField(field: 'url' | 'token' | 'curl', text: string) {
    try {
      await navigator.clipboard.writeText(text)
      setCopiedField(field)
      window.setTimeout(() => setCopiedField((current) => (current === field ? null : current)), 1500)
    } catch {
      // clipboard access can fail silently (permissions, insecure context); nothing to recover
    }
  }

  if (error !== null) {
    return (
      <div className="page-shell">
        <ErrorBanner message={error} />
        <Link to="/executions" className="editor-back mt-4"><Icon name="arrowLeft" size={14} /> Back to executions</Link>
      </div>
    )
  }

  const status = snapshot?.status ?? execution?.status ?? 'unknown'
  const availableActions = getAvailableActions(status)
  const cancelRequested = isCancelRequested(status, execution?.cancel_requested_at)
  const terminal = ['succeeded', 'failed', 'cancelled'].includes(snapshot?.status ?? '')
  const currentError = snapshot !== null ? snapshot.error : execution?.error ?? null
  const hiddenEventCount = Math.max(0, receivedEventCount - log.length)
  const executionWorkflowVersion = execution?.workflow_version ?? workflow?.version

  const eventPanel = (
    <Card className={connection === 'connected' && !terminal ? 'live-panel' : ''}>
      <div className="section-heading"><h2>Event stream</h2><div className="execution-stream-badges"><Badge>{connection}</Badge>{hiddenEventCount > 0 && <Badge color="amber">last {MAX_RUNTIME_EVENTS} · {hiddenEventCount} earlier</Badge>}</div></div>
      <div ref={logRef} className="event-log">
        {log.length === 0 ? (
          <div className="empty-state execution-events-empty">
            {!terminal && <Spinner label="Waiting for execution events" />}
            <p className="empty-state-title">{terminal ? 'No events recorded' : 'Waiting for runtime events'}</p>
            <p className="empty-state-hint">{terminal ? 'This execution reached a terminal state without replayed events.' : 'The live stream is connected. New node events will appear here.'}</p>
          </div>
        ) : log.map((entry, index) => (
          <button
            type="button"
            key={`${entry.timestamp}-${entry.kind}-${index}`}
            className={`event-row${entry.node_id !== null ? ' event-row-action' : ''}`}
            disabled={entry.node_id === null}
            onClick={() => entry.node_id !== null && setSelectedNodeId(entry.node_id)}
          >
            <span className="event-time">{new Date(entry.timestamp).toLocaleTimeString()}</span>
            <span className="event-kind">{entry.kind}</span>
            <span className="event-detail">
              {entry.node_id !== null && <strong>{nodeNameById.get(entry.node_id) ?? `Unknown node ${entry.node_id}`}</strong>}
              {entry.edge_id != null && (() => {
                const edge = edgeById.get(entry.edge_id)
                return <strong>{edge === undefined ? `Unknown route ${entry.edge_id}` : `${nodeNameById.get(edge.source) ?? edge.source} → ${nodeNameById.get(edge.target) ?? edge.target}`}</strong>
              })()}
              {entry.attempt !== null && <span> · attempt {entry.attempt}</span>}
              {entry.iteration != null && <span> · iteration {entry.iteration}{entry.max_iterations != null ? `/${entry.max_iterations}` : ''}</span>}
              {entry.route_taken != null && <span> · route {entry.route_taken ? 'taken' : 'not taken'}</span>}
              {entry.reason != null && <span> · {entry.reason.replaceAll('_', ' ')}</span>}
              {entry.plugin_id != null && <span> · plugin <span className="mono">{entry.plugin_id}</span></span>}
              {entry.plugin_status != null && <span> · {entry.plugin_status}</span>}
              {entry.progress != null && <span> · {entry.progress <= 1 ? Math.round(entry.progress * 100) : Math.round(entry.progress)}%</span>}
              {entry.log_level != null && <span> · {entry.log_level.toUpperCase()}</span>}
              {entry.message != null && <span> · {entry.message}</span>}
              {entry.error !== null && <span className="event-error"> · {entry.error.message}</span>}
            </span>
          </button>
        ))}
      </div>
    </Card>
  )

  return (
    <div className="page-shell execution-page">
      <Link to="/executions" className="editor-back"><Icon name="arrowLeft" size={14} /> Executions</Link>
      <PageHeader
        eyebrow="Live runtime session"
        title="Execution detail"
        description={executionId === undefined ? 'Execution unavailable' : `Inspecting ${executionId.slice(0, 8)} · ${workflowSource === 'snapshot' ? 'persisted run definition' : workflowSource === 'legacy-current' ? 'legacy current-definition fallback' : 'loading definition'}`}
        actions={execution !== null && availableActions.length > 0 ? (
          <>
            {availableActions.includes('cancel') && (
              <Button variant="danger" onClick={() => void onCancel()} disabled={actionBusy || cancelRequested}>
                {cancelRequested ? 'Cancel requested' : 'Cancel'}
              </Button>
            )}
            {availableActions.includes('retry') && <Button variant="secondary" onClick={() => void onRetry()} disabled={actionBusy}>Retry from checkpoint</Button>}
            {availableActions.includes('resume') && <Button onClick={() => setResumeOpen(true)} disabled={actionBusy}>Resume</Button>}
          </>
        ) : undefined}
      />
      {actionError !== null && <ErrorBanner message={actionError} />}

      {execution === null || workflow === null ? (
        <div className="route-loading"><Spinner label="Loading execution and workflow" /></div>
      ) : (
        <div className="execution-content">
          <div className="execution-identity">
            <Badge color={statusColor(status)}>{statusLabel(status)}</Badge>
            {cancelRequested && <Badge color="amber">Cancel requested</Badge>}
            <span className="mono">{execution.execution_id}</span>
            <Link to={`/workflows/${execution.workflow_id}`} className="table-link mono">{workflow.name} · v{executionWorkflowVersion ?? workflow.version}</Link>
            <Badge color={workflowSource === 'snapshot' ? 'green' : 'amber'}>{workflowSource === 'snapshot' ? 'execution snapshot' : 'current fallback'}</Badge>
            <Badge color={connection === 'connected' && !terminal ? 'amber' : 'slate'}>{connection === 'connected' && !terminal ? 'live' : connection}</Badge>
            {execution.parent_execution_id != null && (
              <Link to={`/executions/${execution.parent_execution_id}`} className="table-link mono">
                Started by {execution.parent_execution_id.slice(0, 8)}
              </Link>
            )}
          </div>

          <div className="metric-strip">
            <div className="metric-item"><span className="metric-label">Started</span><span className="metric-value metric-value-time">{formatTimestamp(execution.started_at)}</span></div>
            <div className="metric-item"><span className="metric-label">Finished</span><span className="metric-value metric-value-time">{formatTimestamp(snapshot?.finished_at ?? execution.finished_at)}</span></div>
            <div className="metric-item"><span className="metric-label">State</span><span className="metric-value metric-value-time">{statusLabel(status)}</span></div>
            <div className="metric-item"><span className="metric-label">Runtime events</span><span className="metric-value">{log.length}</span></div>
          </div>

          {currentError !== null && <ErrorBanner message={currentError.message} />}
          {streamError !== null && <ErrorBanner message={streamError} />}
          {workflowSource === 'legacy-current' && (
            <div className="legacy-workflow-warning" role="status">
              <strong>Legacy execution: persisted workflow snapshot unavailable.</strong>
              <span>This graph uses current workflow v{workflow.version}{execution?.workflow_version == null ? '' : `; the execution reported v${execution.workflow_version}`}. Nodes and routes may differ from what actually ran.</span>
            </div>
          )}
          {streamGap > 0 && (
            <div className="continuity-warning" role="alert">
              <span><strong>{streamGap} events omitted.</strong> This trace is no longer continuous; reload or reconnect before relying on event order.</span>
              <div><Button variant="ghost" onClick={() => window.location.reload()}>Reload page</Button><Button variant="secondary" onClick={() => setStreamGeneration((generation) => generation + 1)}>Reconnect stream</Button></div>
            </div>
          )}

          {status === 'paused' && execution.resume_url != null && execution.resume_token != null && (
            <Card className="resume-access-card">
              <div className="section-heading"><h2>Waiting for a decision</h2><Badge color="indigo">Deadline: {resumeDeadlineLocal(execution.resume_deadline)}</Badge></div>
              {waitAutoResumeMessage !== null && <p className="field-hint">{waitAutoResumeMessage}</p>}
              <div className="flex flex-col gap-3">
                <div className="flex items-center gap-2">
                  <span className="mono text-xs text-slate-400">{execution.resume_url}</span>
                  <Button variant="ghost" onClick={() => void copyResumeField('url', execution.resume_url as string)}>{copiedField === 'url' ? 'Copied' : 'Copy'}</Button>
                </div>
                <div className="flex items-center gap-2">
                  <span className="mono text-sm">{tokenRevealed ? execution.resume_token : maskResumeToken(execution.resume_token)}</span>
                  <Button variant="secondary" onClick={() => setTokenRevealed((current) => !current)}>{tokenRevealed ? 'Hide' : 'Reveal'}</Button>
                  <Button variant="ghost" onClick={() => void copyResumeField('token', execution.resume_token as string)}>{copiedField === 'token' ? 'Copied' : 'Copy'}</Button>
                </div>
                <div className="flex items-center gap-2">
                  <pre className="mono text-xs" style={{ whiteSpace: 'pre-wrap', wordBreak: 'break-all' }}>
                    {buildResumeCurl(execution.resume_url, execution.resume_token)}
                  </pre>
                  <Button
                    variant="ghost"
                    onClick={() => void copyResumeField('curl', buildResumeCurl(execution.resume_url as string, execution.resume_token as string))}
                  >
                    {copiedField === 'curl' ? 'Copied' : 'Copy'}
                  </Button>
                  {execution.resume_form_url != null && (
                    <a href={execution.resume_form_url} target="_blank" rel="noreferrer" className="table-link">
                      Open the form
                    </a>
                  )}
                </div>
                <p className="field-hint">
                  Resuming without a platform login presents this token in the <span className="mono">X-FlowOS-Resume-Token</span> header;
                  it is single-use and stops working the moment this run leaves paused.
                </p>
              </div>
            </Card>
          )}

          {childExecutions.length > 0 && (
            <Card>
              <div className="section-heading"><h2>Child runs</h2><Badge>{childExecutions.length}</Badge></div>
              <ul className="flex flex-col gap-2">
                {childExecutions.map((child) => (
                  <li key={child.execution_id} className="flex items-center gap-2">
                    <Badge color={statusColor(child.status)}>{statusLabel(child.status)}</Badge>
                    <Link to={`/executions/${child.execution_id}`} className="table-link mono">{child.execution_id.slice(0, 8)}</Link>
                  </li>
                ))}
              </ul>
            </Card>
          )}

          {primary !== undefined && (primary.state === 'error' || primary.state === 'running' || primary.state === 'waiting') && (
            <button type="button" className={`runtime-attention runtime-attention-${primary.state}`} onClick={() => setSelectedNodeId(primary.nodeId)}>
              <span className="runtime-attention-icon"><Icon name={primary.state === 'error' ? 'activity' : 'run'} size={16} /></span>
              <span><small>{primary.state === 'error' ? 'Needs attention' : primary.state === 'waiting' ? 'Waiting for input' : 'Currently active'}</small><strong>{primary.nodeName}</strong></span>
              <Badge color={runtimeBadgeColor(primary.state)}>{primary.label}</Badge>
            </button>
          )}

          <Card className="execution-map-card">
            <div className="section-heading execution-map-heading">
              <div><p className="eyebrow">Execution graph</p><h2>{workflow.name}</h2></div>
              <div className="execution-graph-legend" aria-label="Graph legend"><span className="legend-route active">active</span><span className="legend-route observed">observed</span>{topology.loopEdgeIds.size > 0 && <span className="legend-route loop">bounded loop</span>}</div>
            </div>
            <div className="execution-map-layout">
              <div className="execution-flow" aria-label={`Execution graph for ${workflow.name}`}>
                <ReactFlow
                  nodes={flowNodes}
                  edges={flowEdges}
                  nodeTypes={EXECUTION_NODE_TYPES}
                  edgeTypes={EXECUTION_EDGE_TYPES}
                  onNodeClick={(_, node) => setSelectedNodeId(node.id)}
                  nodesConnectable={false}
                  nodesDraggable={false}
                  elementsSelectable
                  fitView
                  fitViewOptions={{ padding: 0.25, maxZoom: 1.1 }}
                  minZoom={0.35}
                  maxZoom={1.5}
                  colorMode="dark"
                  proOptions={{ hideAttribution: true }}
                >
                  <Background variant={BackgroundVariant.Dots} gap={24} size={1} color="#242422" />
                  <Controls showInteractive={false} />
                </ReactFlow>
              </div>
              <aside className="execution-node-panel" aria-live="polite"><NodeEvidence summary={selectedSummary} /></aside>
            </div>
          </Card>

          {connection === 'connected' && !terminal ? (
            <BorderBeam size="line" colorVariant="mono" theme="dark" strength={0.45} duration={4.5} borderRadius={10}>{eventPanel}</BorderBeam>
          ) : eventPanel}
        </div>
      )}

      {resumeOpen && <ResumeExecutionDialog onClose={() => setResumeOpen(false)} onResume={onResume} />}
    </div>
  )
}
