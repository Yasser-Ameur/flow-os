import {
  applyEdgeChanges,
  applyNodeChanges,
  Background,
  BackgroundVariant,
  Controls,
  MarkerType,
  ReactFlow,
  ReactFlowProvider,
  useReactFlow,
} from '@xyflow/react'
import type {
  Connection,
  OnSelectionChangeParams,
  NodeChange,
  EdgeChange,
} from '@xyflow/react'
import '@xyflow/react/dist/style.css'
import { useCallback, useEffect, useMemo, useRef, useState } from 'react'
import { Link, useNavigate, useParams } from 'react-router-dom'

import { api, ApiError } from '../api/client'
import type { CredentialSummary, EdgeModel, NodeManifestRead, NodeModel, WorkflowRead } from '../api/types'
import { Badge, Button, ErrorBanner, Modal, Spinner } from '../components/ui'
import { Icon } from '../components/icons'
import {
  EdgeConfigPanel,
  InspectorEmpty,
  NodeConfigPanel,
} from '../components/editor/NodeConfigPanel'
import { NodePalette } from '../components/editor/NodePalette'
import { RunWorkflowDialog } from '../components/editor/RunWorkflowDialog'
import { WorkflowSettingsDrawer } from '../components/editor/WorkflowSettingsDrawer'
import { WorkflowTransferDialog } from '../components/editor/WorkflowTransferDialog'
import { WorkflowEdge } from '../components/editor/WorkflowEdge'
import { WorkflowNode } from '../components/editor/WorkflowNode'
import type {
  JoinPolicy,
  WorkflowEdgeData,
  WorkflowFlowEdge,
  WorkflowFlowNode,
} from '../components/editor/WorkflowNode'
import { nodeConfigState, nodeVisual } from '../components/editor/nodeVisual'
import { edgePresentation } from '../components/editor/edgeVisual'
import { analyzePortBindings, outputDataKey, portHandle, portName, semanticPorts } from '../components/editor/ports'
import { canonicalDefinition, definitionFromFlow } from '../lib/definition'
import { analyzeGraph } from '../lib/graphTopology'
import { createHistory, recordHistory, redoHistory, undoHistory } from '../lib/editorHistory'
import type { EditorHistory } from '../lib/editorHistory'
import { validateWorkflowDraftForImport } from '../lib/draftValidation'
import { layoutWorkflow } from '../lib/layout'
import { downloadWorkflowDraft, exportWorkflowDraft, parseWorkflowDraft } from '../lib/workflowDraft'
import { useAuth } from '../store/auth'
import { useWorkflows } from '../store/workflows'

type Selection = { kind: 'node' | 'edge'; id: string } | null

interface EditorSnapshot {
  name: string
  description: string
  nodes: WorkflowFlowNode[]
  edges: WorkflowFlowEdge[]
  key: string
}

function editorSnapshot(name: string, description: string, nodes: WorkflowFlowNode[], edges: WorkflowFlowEdge[]): EditorSnapshot {
  const positions = [...nodes]
    .sort((left, right) => left.id.localeCompare(right.id))
    .map((node) => [node.id, node.position.x, node.position.y])
  const key = JSON.stringify({ name, description, definition: canonicalDefinition(nodes, edges), positions })
  return {
    name,
    description,
    key,
    nodes: nodes.map((node) => ({
      ...node,
      selected: false,
      dragging: false,
      position: { ...node.position },
      data: { ...node.data, config: structuredClone(node.data.config) },
    })),
    edges: edges.map((edge) => ({
      ...edge,
      selected: false,
      data: edge.data === undefined ? undefined : {
        ...edge.data,
        loop: edge.data.loop == null ? null : { ...edge.data.loop },
      },
    })),
  }
}

function materializeFlow(
  nodes: readonly NodeModel[],
  edges: readonly EdgeModel[],
  registry: readonly NodeManifestRead[],
  requestedPositions: Readonly<Record<string, { x: number; y: number }>>,
  onDelete: (id: string) => void,
): { nodes: WorkflowFlowNode[]; edges: WorkflowFlowEdge[] } {
  const fallbackPositions = layoutWorkflow(nodes, edges)
  const flowNodes: WorkflowFlowNode[] = nodes.map((node) => {
    const manifest = registry.find((candidate) => candidate.node_type === node.node_type)
    const validation = nodeConfigState(manifest, node.config)
    return {
      id: node.id,
      type: 'workflow',
      position: requestedPositions[node.id] ?? fallbackPositions[node.id] ?? { x: 0, y: 0 },
      data: {
        label: node.name,
        nodeType: node.node_type,
        config: node.config,
        inputPorts: semanticPorts(manifest, 'input'),
        outputPorts: semanticPorts(manifest, 'output'),
        joinPolicy: node.join_policy ?? 'all',
        joinThreshold: node.join_threshold ?? null,
        state: validation.state,
        stateLabel: validation.label,
        tone: nodeVisual(node.node_type, manifest?.category).tone,
        onDelete: () => onDelete(node.id),
      },
    }
  })
  const flowEdges: WorkflowFlowEdge[] = edges.map((edge) => {
    const sourceNode = nodes.find((node) => node.id === edge.source)
    const targetNode = nodes.find((node) => node.id === edge.target)
    const sourceManifest = registry.find((candidate) => candidate.node_type === sourceNode?.node_type)
    const targetManifest = registry.find((candidate) => candidate.node_type === targetNode?.node_type)
    const outputs = semanticPorts(sourceManifest, 'output')
    const inputs = semanticPorts(targetManifest, 'input')
    const sourcePort = edge.data_key == null
      ? outputs[0] ?? 'output'
      : outputs.includes(edge.data_key) ? edge.data_key : outputs.includes('*') ? '*' : edge.data_key
    const targetPort = edge.input_key == null
      ? inputs[0] ?? 'input'
      : inputs.includes(edge.input_key) ? edge.input_key : inputs.includes('*') ? '*' : edge.input_key
    return {
      id: edge.id,
      source: edge.source,
      target: edge.target,
      sourceHandle: portHandle('output', sourcePort),
      targetHandle: portHandle('input', targetPort),
      type: 'workflow',
      data: {
        condition: edge.condition,
        data_key: edge.data_key,
        input_key: edge.input_key ?? null,
        aggregation: edge.aggregation ?? null,
        loop: edge.loop ?? null,
      },
    }
  })
  return { nodes: flowNodes, edges: flowEdges }
}

interface SemanticIssue {
  severity: 'error' | 'warning'
  code: string
  message: string
  nodeId?: string
  edgeId?: string
}

function semanticIssues(detail: unknown): SemanticIssue[] {
  if (!Array.isArray(detail)) return []
  return detail.flatMap((candidate) => {
    if (candidate === null || typeof candidate !== 'object') return []
    const issue = candidate as Record<string, unknown>
    if (typeof issue.message !== 'string') return []
    return [{
      severity: issue.severity === 'warning' ? 'warning' as const : 'error' as const,
      code: typeof issue.code === 'string' ? issue.code : 'validation_error',
      message: issue.message,
      nodeId: typeof issue.node_id === 'string' ? issue.node_id : undefined,
      edgeId: typeof issue.edge_id === 'string' ? issue.edge_id : undefined,
    }]
  })
}

function ValidationIssueList({ issues }: { issues: readonly { severity: 'error' | 'warning'; code: string; message: string }[] }) {
  if (issues.length === 0) return null
  return (
    <div className="semantic-issue-list" role="alert">
      {issues.map((issue, index) => (
        <div className={`semantic-issue semantic-issue-${issue.severity}`} key={`${issue.code}-${index}`}>
          <strong>{issue.code.replaceAll('_', ' ')}</strong>
          <p>{issue.message}</p>
        </div>
      ))}
    </div>
  )
}

function WorkflowEditor() {
  const { workflowId } = useParams<{ workflowId: string }>()
  const navigate = useNavigate()
  const rf = useReactFlow()
  const rfRef = useRef(rf)
  rfRef.current = rf

  const hasPermission = useAuth((state) => state.hasPermission)
  const canWrite = hasPermission('workflow.write')
  const canExecute = hasPermission('workflow.execute')
  const allWorkflows = useWorkflows((state) => state.workflows)
  const loadWorkflows = useWorkflows((state) => state.load)

  useEffect(() => {
    void loadWorkflows()
  }, [loadWorkflows])

  const [workflow, setWorkflow] = useState<WorkflowRead | null>(null)
  const [manifests, setManifests] = useState<NodeManifestRead[]>([])
  // Loaded so the inspector can offer a credential selector for nodes that
  // declare requirements. A caller without credential.read simply gets an
  // empty list and the free-text fallback.
  const [credentials, setCredentials] = useState<CredentialSummary[]>([])
  const [loading, setLoading] = useState(true)
  const [error, setError] = useState<string | null>(null)
  const [flowNodes, setFlowNodes] = useState<WorkflowFlowNode[]>([])
  const [flowEdges, setFlowEdges] = useState<WorkflowFlowEdge[]>([])
  const [selection, setSelection] = useState<Selection>(null)
  const [name, setName] = useState('')
  const [description, setDescription] = useState('')
  const [savedGraph, setSavedGraph] = useState('')
  const [saving, setSaving] = useState(false)
  const [saveError, setSaveError] = useState<string | null>(null)
  const [serverValidation, setServerValidation] = useState<{ fingerprint: string; issues: SemanticIssue[] } | null>(null)
  const [running, setRunning] = useState(false)
  const [runDialogOpen, setRunDialogOpen] = useState(false)
  const [transferOpen, setTransferOpen] = useState(false)
  const [settingsOpen, setSettingsOpen] = useState(false)
  // The server never serializes the webhook secret back (masked by design); `undefined`
  // means "unknown/untouched this session" and is omitted from the save payload so an
  // untouched secret is not clobbered by a plain Save.
  const [webhookSecret, setWebhookSecret] = useState<string | null | undefined>(undefined)
  const [maxDurationSeconds, setMaxDurationSeconds] = useState<number | null>(null)
  const [errorWorkflowId, setErrorWorkflowId] = useState<string | null>(null)
  const [versionConflict, setVersionConflict] = useState<{ expected: number; actual?: number } | null>(null)
  const [reloadingVersion, setReloadingVersion] = useState(false)
  const [paletteOpen, setPaletteOpen] = useState(false)
  const [inspectorOpen, setInspectorOpen] = useState(false)
  const paletteButtonRef = useRef<HTMLButtonElement>(null)
  const inspectorButtonRef = useRef<HTMLButtonElement>(null)
  const palettePanelRef = useRef<HTMLElement>(null)
  const inspectorPanelRef = useRef<HTMLElement>(null)
  const historyRef = useRef<EditorHistory<EditorSnapshot> | null>(null)
  const [historyRevision, setHistoryRevision] = useState(0)

  const nodeTypes = useMemo(() => ({ workflow: WorkflowNode }), [])
  const edgeTypes = useMemo(() => ({ workflow: WorkflowEdge }), [])
  const topology = useMemo(
    () => analyzeGraph(flowNodes.map((node) => node.id), flowEdges.map((edge) => ({
      id: edge.id,
      source: edge.source,
      target: edge.target,
      loop: edge.data?.loop ?? null,
      input_key: edge.data?.input_key ?? null,
      aggregation: edge.data?.aggregation ?? null,
    }))),
    [flowEdges, flowNodes],
  )
  const portBindings = useMemo(
    () => analyzePortBindings(
      flowNodes.map((node) => ({ id: node.id, node_type: node.data.nodeType })),
      flowEdges.map((edge) => ({
        id: edge.id,
        source: edge.source,
        target: edge.target,
        data_key: edge.data?.data_key,
        input_key: edge.data?.input_key,
      })),
      manifests,
    ),
    [flowEdges, flowNodes, manifests],
  )
  const editFingerprint = useMemo(
    () => JSON.stringify({ name, description, definition: canonicalDefinition(flowNodes, flowEdges) }),
    [description, flowEdges, flowNodes, name],
  )
  const currentServerIssues = useMemo(
    () => serverValidation?.fingerprint === editFingerprint ? serverValidation.issues : [],
    [editFingerprint, serverValidation],
  )
  const currentHistorySnapshot = useMemo(
    () => editorSnapshot(name, description, flowNodes, flowEdges),
    [description, flowEdges, flowNodes, name],
  )
  const renderedNodes = useMemo(
    () => flowNodes.map((node) => {
      const issue = currentServerIssues.find((candidate) => candidate.nodeId === node.id && candidate.severity === 'error')
      const invalidInputPorts = portBindings.invalidInputs.get(node.id) ?? []
      const invalidOutputPorts = portBindings.invalidOutputs.get(node.id) ?? []
      const invalidPortCount = invalidInputPorts.length + invalidOutputPorts.length
      return {
        ...node,
        data: {
          ...node.data,
          inboundCount: topology.inboundCount.get(node.id) ?? 0,
          inputPorts: [...new Set([...(node.data.inputPorts ?? ['input']), ...invalidInputPorts])],
          outputPorts: [...new Set([...(node.data.outputPorts ?? ['output']), ...invalidOutputPorts])],
          invalidInputPorts,
          invalidOutputPorts,
          state: issue === undefined && invalidPortCount === 0 ? node.data.state : 'error',
          stateLabel: issue !== undefined
            ? `Validation · ${issue.code.replaceAll('_', ' ')}`
            : invalidPortCount > 0 ? `Ports · ${invalidPortCount} invalid` : node.data.stateLabel,
        },
      }
    }),
    [currentServerIssues, flowNodes, portBindings.invalidInputs, portBindings.invalidOutputs, topology.inboundCount],
  )
  const renderedEdges = useMemo(
    () => flowEdges.map((edge) => {
      const isUndeclaredCycle = topology.feedbackEdgeIds.has(edge.id)
      const hasEdgeError = topology.issues.some((issue) => issue.severity === 'error' && issue.edgeId === edge.id)
        || portBindings.issues.some((issue) => issue.edgeId === edge.id)
        || currentServerIssues.some((issue) => issue.severity === 'error' && issue.edgeId === edge.id)
      const data = {
        condition: null,
        data_key: null,
        ...edge.data,
        presentation: isUndeclaredCycle
          ? 'UNBOUNDED CYCLE · mark as loop'
          : edgePresentation({ condition: null, data_key: null, ...edge.data })
            ?? (edge.data?.loop != null ? 'feedback route' : undefined),
        runtimeState: edge.data?.loop == null && hasEdgeError ? 'error' as const : undefined,
      }
      return {
        ...edge,
        type: 'workflow',
        data,
        markerEnd: { type: MarkerType.ArrowClosed, width: 14, height: 14 },
      }
    }),
    [currentServerIssues, flowEdges, portBindings.issues, topology.feedbackEdgeIds, topology.issues],
  )

  const removeNode = useCallback((id: string) => {
    setFlowNodes((nodes) => nodes.filter((node) => node.id !== id))
    setFlowEdges((edges) => edges.filter((edge) => edge.source !== id && edge.target !== id))
    setSelection((current) => (current?.id === id ? null : current))
  }, [])

  useEffect(() => {
    if (workflowId === undefined) {
      return
    }
    const id = workflowId
    let cancelled = false
    async function load() {
      setLoading(true)
      setError(null)
      try {
        const [loaded, registry, storedCredentials] = await Promise.all([
          api.getWorkflow(id),
          api.listNodes(),
          api.listCredentials().catch(() => [] as CredentialSummary[]),
        ])
        if (cancelled) {
          return
        }
        const { nodes, edges } = materializeFlow(loaded.nodes, loaded.edges, registry, {}, removeNode)
        setWorkflow(loaded)
        setManifests(registry)
        setCredentials(storedCredentials)
        setFlowNodes(nodes)
        setFlowEdges(edges)
        setName(loaded.name)
        setDescription(loaded.description ?? '')
        setWebhookSecret(undefined)
        setMaxDurationSeconds(loaded.max_duration_seconds ?? null)
        setErrorWorkflowId(loaded.error_workflow_id ?? null)
        setSavedGraph(canonicalDefinition(nodes, edges))
        historyRef.current = createHistory(editorSnapshot(loaded.name, loaded.description ?? '', nodes, edges))
        setHistoryRevision((revision) => revision + 1)
        window.setTimeout(() => rfRef.current.fitView({ padding: 0.2 }), 50)
      } catch (err) {
        if (!cancelled) {
          setError(err instanceof ApiError ? err.message : 'failed to load workflow')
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
  }, [workflowId, removeNode])

  const restoreSnapshot = useCallback((snapshot: EditorSnapshot) => {
    setName(snapshot.name)
    setDescription(snapshot.description)
    setFlowNodes(snapshot.nodes)
    setFlowEdges(snapshot.edges)
    setSelection(null)
    setSaveError(null)
    setServerValidation(null)
  }, [])

  const undo = useCallback(() => {
    let history = historyRef.current
    if (history === null) return
    if (history.present.key !== currentHistorySnapshot.key) history = recordHistory(history, currentHistorySnapshot)
    if (history.past.length === 0) return
    const next = undoHistory(history)
    historyRef.current = next
    restoreSnapshot(next.present)
    setHistoryRevision((revision) => revision + 1)
  }, [currentHistorySnapshot, restoreSnapshot])

  const redo = useCallback(() => {
    let history = historyRef.current
    if (history === null) return
    if (history.present.key !== currentHistorySnapshot.key) history = recordHistory(history, currentHistorySnapshot)
    if (history.future.length === 0) return
    const next = redoHistory(history)
    historyRef.current = next
    restoreSnapshot(next.present)
    setHistoryRevision((revision) => revision + 1)
  }, [currentHistorySnapshot, restoreSnapshot])

  useEffect(() => {
    const history = historyRef.current
    if (history === null || history.present.key === currentHistorySnapshot.key) return
    const timer = window.setTimeout(() => {
      const latest = historyRef.current
      if (latest === null || latest.present.key === currentHistorySnapshot.key) return
      historyRef.current = recordHistory(latest, currentHistorySnapshot)
      setHistoryRevision((revision) => revision + 1)
    }, 250)
    return () => window.clearTimeout(timer)
  }, [currentHistorySnapshot])

  useEffect(() => {
    function historyShortcut(event: KeyboardEvent) {
      if (!canWrite || (!event.ctrlKey && !event.metaKey) || event.altKey) return
      if (event.target instanceof Element && event.target.closest('.monaco-editor') !== null) return
      const key = event.key.toLowerCase()
      if (key !== 'z' && key !== 'y') return
      event.preventDefault()
      if (key === 'y' || event.shiftKey) redo()
      else undo()
    }
    document.addEventListener('keydown', historyShortcut)
    return () => document.removeEventListener('keydown', historyShortcut)
  }, [canWrite, redo, undo])

  useEffect(() => {
    if (!paletteOpen && !inspectorOpen) return
    const activePanel = paletteOpen ? palettePanelRef.current : inspectorPanelRef.current
    const returnTarget = paletteOpen ? paletteButtonRef.current : inspectorButtonRef.current
    const focusTarget = activePanel?.querySelector<HTMLElement>('input, button:not(:disabled), select, textarea')
    window.requestAnimationFrame(() => (focusTarget ?? activePanel)?.focus())

    function closeDrawers(event: KeyboardEvent) {
      if (event.key !== 'Escape') return
      event.preventDefault()
      setPaletteOpen(false)
      setInspectorOpen(false)
      returnTarget?.focus()
    }

    document.addEventListener('keydown', closeDrawers)
    return () => document.removeEventListener('keydown', closeDrawers)
  }, [inspectorOpen, paletteOpen])

  const onNodesChange = useCallback((changes: NodeChange<WorkflowFlowNode>[]) => {
    setFlowNodes((nodes) => applyNodeChanges(changes, nodes))
    const removed = changes.filter((change) => change.type === 'remove').map((change) => change.id)
    if (removed.length > 0) {
      setFlowEdges((edges) =>
        edges.filter((edge) => !removed.includes(edge.source) && !removed.includes(edge.target)),
      )
    }
  }, [])

  const onEdgesChange = useCallback((changes: EdgeChange<WorkflowFlowEdge>[]) => {
    setFlowEdges((edges) => applyEdgeChanges(changes, edges))
  }, [])

  const onConnect = useCallback((connection: Connection) => {
    if (connection.source === null || connection.target === null) {
      return
    }
    const targetInput = portName(connection.targetHandle)
    const edge: WorkflowFlowEdge = {
      id: crypto.randomUUID(),
      source: connection.source,
      target: connection.target,
      sourceHandle: connection.sourceHandle,
      targetHandle: connection.targetHandle,
      type: 'workflow',
      data: {
        condition: null,
        data_key: outputDataKey(connection.sourceHandle),
        input_key: targetInput,
        aggregation: null,
        loop: null,
      },
    }
    setFlowEdges((edges) => {
      const collides = edges.some((candidate) => (
        candidate.target === edge.target
        && (candidate.data?.input_key ?? candidate.source) === (targetInput ?? edge.source)
      ))
      if (!collides) return [...edges, edge]
      return [
        ...edges.map((candidate) => (
          candidate.target === edge.target
          && (candidate.data?.input_key ?? candidate.source) === (targetInput ?? edge.source)
            ? { ...candidate, data: { condition: null, data_key: null, ...candidate.data, aggregation: 'list' as const } }
            : candidate
        )),
        { ...edge, data: { condition: null, data_key: null, ...edge.data, aggregation: 'list' as const } },
      ]
    })
  }, [])

  const onSelectionChange = useCallback(
    (params: OnSelectionChangeParams<WorkflowFlowNode, WorkflowFlowEdge>) => {
      if (params.nodes.length > 0) {
        setSelection({ kind: 'node', id: params.nodes[0]?.id ?? '' })
        setPaletteOpen(false)
        setInspectorOpen(true)
      } else if (params.edges.length > 0) {
        setSelection({ kind: 'edge', id: params.edges[0]?.id ?? '' })
        setPaletteOpen(false)
        setInspectorOpen(true)
      } else {
        setSelection(null)
      }
    },
    [],
  )

  const addNode = useCallback(
    (nodeType: string, displayName: string) => {
      const id = crypto.randomUUID()
      const manifest = manifests.find((candidate) => candidate.node_type === nodeType)
      const validation = nodeConfigState(manifest, {})
      const position = rf.screenToFlowPosition({
        x: window.innerWidth / 2,
        y: window.innerHeight / 2,
      })
      const node: WorkflowFlowNode = {
        id,
        type: 'workflow',
        position,
        data: {
          label: displayName,
          nodeType,
          config: {},
          inputPorts: semanticPorts(manifest, 'input'),
          outputPorts: semanticPorts(manifest, 'output'),
          joinPolicy: 'all',
          joinThreshold: null,
          state: validation.state,
          stateLabel: validation.label,
          tone: nodeVisual(nodeType, manifest?.category).tone,
          onDelete: () => removeNode(id),
        },
      }
      setFlowNodes((nodes) => [...nodes, node])
      setSelection({ kind: 'node', id })
      setPaletteOpen(false)
      setInspectorOpen(true)
    },
    [manifests, rf, removeNode],
  )

  function renameNode(id: string, label: string) {
    setFlowNodes((nodes) =>
      nodes.map((node) => (node.id === id ? { ...node, data: { ...node.data, label } } : node)),
    )
  }

  function setNodeConfig(id: string, config: Record<string, unknown>) {
    setFlowNodes((nodes) =>
      nodes.map((node) => {
        if (node.id !== id) return node
        const validation = nodeConfigState(
          manifests.find((manifest) => manifest.node_type === node.data.nodeType),
          config,
        )
        return { ...node, data: { ...node.data, config, state: validation.state, stateLabel: validation.label } }
      }),
    )
  }

  function setNodeJoin(id: string, joinPolicy: JoinPolicy, joinThreshold: number | null) {
    setFlowNodes((nodes) => nodes.map((node) => (
      node.id === id
        ? { ...node, data: { ...node.data, joinPolicy, joinThreshold } }
        : node
    )))
  }

  function setEdgeData(id: string, patch: Partial<WorkflowEdgeData>) {
    setFlowEdges((edges) =>
      edges.map((edge) => {
        if (edge.id !== id) return edge
        const data = { condition: null, data_key: null, input_key: null, aggregation: null, loop: null, ...edge.data, ...patch }
        const defaultSourcePort = flowNodes.find((node) => node.id === edge.source)?.data.outputPorts?.[0] ?? 'output'
        const defaultTargetPort = flowNodes.find((node) => node.id === edge.target)?.data.inputPorts?.[0] ?? 'input'
        const sourcePort = patch.data_key !== undefined
          ? portHandle('output', patch.data_key ?? defaultSourcePort)
          : edge.sourceHandle
        const targetPort = patch.input_key !== undefined
          ? portHandle('input', patch.input_key ?? defaultTargetPort)
          : edge.targetHandle
        return { ...edge, sourceHandle: sourcePort, targetHandle: targetPort, data }
      }),
    )
  }

  function deleteSelected() {
    if (selection === null) {
      return
    }
    if (selection.kind === 'node') {
      removeNode(selection.id)
    } else {
      setFlowEdges((edges) => edges.filter((edge) => edge.id !== selection.id))
      setSelection(null)
    }
  }

  const graphDirty = savedGraph !== canonicalDefinition(flowNodes, flowEdges)
  const headerDirty =
    workflow !== null && (name !== workflow.name || description !== (workflow.description ?? ''))
  const dirty = graphDirty || headerDirty

  const selectedNode =
    selection?.kind === 'node' ? flowNodes.find((node) => node.id === selection.id) : undefined
  const selectedEdge =
    selection?.kind === 'edge' ? flowEdges.find((edge) => edge.id === selection.id) : undefined
  const selectedSource = selectedEdge === undefined ? undefined : flowNodes.find((node) => node.id === selectedEdge.source)
  const selectedTarget = selectedEdge === undefined ? undefined : flowNodes.find((node) => node.id === selectedEdge.target)

  const joinIssues = flowNodes.flatMap((node) => {
    const inbound = topology.inboundCount.get(node.id) ?? 0
    if (node.data.joinPolicy !== 'quorum') return []
    const threshold = node.data.joinThreshold
    if (threshold !== null && threshold !== undefined && Number.isInteger(threshold) && threshold >= 1 && threshold <= inbound) return []
    return [{
      severity: 'error' as const,
      code: 'invalid_quorum',
      message: `${node.data.label}: quorum must be a whole number from 1 to ${inbound}.`,
      nodeId: node.id,
    }]
  })
  const graphIssues = [...topology.issues, ...portBindings.issues, ...joinIssues, ...currentServerIssues]
  const blockingIssues = graphIssues.filter((issue) => issue.severity === 'error')
  const graphValid = blockingIssues.length === 0
  const draftJson = useMemo(
    () => exportWorkflowDraft(name, description, flowNodes, flowEdges),
    [description, flowEdges, flowNodes, name],
  )
  const history = historyRef.current
  void historyRevision
  const canUndo = canWrite && history !== null && (history.past.length > 0 || history.present.key !== currentHistorySnapshot.key)
  const canRedo = canWrite && history !== null && history.present.key === currentHistorySnapshot.key && history.future.length > 0

  function importDraft(text: string): string[] {
    const parsed = parseWorkflowDraft(text)
    if (!parsed.ok) return parsed.issues
    const draft = parsed.draft
    const importIssues = validateWorkflowDraftForImport(draft, manifests)
    if (importIssues.length > 0) return importIssues
    const graph = materializeFlow(draft.nodes, draft.edges, manifests, draft.editor.positions, removeNode)
    setName(draft.name)
    setDescription(draft.description ?? '')
    setFlowNodes(graph.nodes)
    setFlowEdges(graph.edges)
    setSelection(null)
    setSaveError(null)
    setServerValidation(null)
    setVersionConflict(null)
    window.setTimeout(() => rfRef.current.fitView({ padding: 0.2 }), 50)
    return []
  }

  async function reloadServerVersion() {
    if (workflow === null) return
    setReloadingVersion(true)
    try {
      const loaded = await api.getWorkflow(workflow.id)
      const graph = materializeFlow(loaded.nodes, loaded.edges, manifests, {}, removeNode)
      setWorkflow(loaded)
      setName(loaded.name)
      setDescription(loaded.description ?? '')
      setWebhookSecret(undefined)
      setMaxDurationSeconds(loaded.max_duration_seconds ?? null)
      setErrorWorkflowId(loaded.error_workflow_id ?? null)
      setFlowNodes(graph.nodes)
      setFlowEdges(graph.edges)
      setSavedGraph(canonicalDefinition(graph.nodes, graph.edges))
      setSelection(null)
      setSaveError(null)
      setServerValidation(null)
      setVersionConflict(null)
      historyRef.current = createHistory(editorSnapshot(loaded.name, loaded.description ?? '', graph.nodes, graph.edges))
      setHistoryRevision((revision) => revision + 1)
      window.setTimeout(() => rfRef.current.fitView({ padding: 0.2 }), 50)
    } catch (err) {
      setSaveError(err instanceof ApiError ? err.message : 'failed to reload server version')
    } finally {
      setReloadingVersion(false)
    }
  }

  async function onSave() {
    if (workflow === null) {
      return
    }
    if (!graphValid) {
      setSaveError(`Resolve ${blockingIssues.length} graph ${blockingIssues.length === 1 ? 'error' : 'errors'} before saving.`)
      return
    }
    setSaving(true)
    setSaveError(null)
    try {
      const { nodes, edges } = definitionFromFlow(flowNodes, flowEdges)
      const updated = await api.updateWorkflow(workflow.id, {
        name,
        description: description.trim() || null,
        nodes,
        edges,
        expected_version: workflow.version,
        // `undefined` fields below are dropped by JSON.stringify, so an untouched
        // webhook secret is never overwritten with null by this PUT.
        webhook_secret: webhookSecret,
        max_duration_seconds: maxDurationSeconds,
        error_workflow_id: errorWorkflowId,
      })
      setWorkflow(updated)
      setSavedGraph(canonicalDefinition(flowNodes, flowEdges))
      setServerValidation(null)
      setVersionConflict(null)
    } catch (err) {
      if (err instanceof ApiError && (err.status === 409 || err.status === 412)) {
        const detail = err.detail !== null && typeof err.detail === 'object' ? err.detail as Record<string, unknown> : null
        const actual = typeof detail?.actual_version === 'number' ? detail.actual_version : undefined
        setVersionConflict({ expected: workflow.version, actual })
        setSaveError(`Version conflict: this workflow changed after v${workflow.version} was loaded. Your draft is preserved; reload before retrying.`)
      } else if (err instanceof ApiError) {
        const issues = semanticIssues(err.detail)
        if (issues.length > 0) {
          setServerValidation({ fingerprint: editFingerprint, issues })
          setSaveError(`Runtime validation found ${issues.length} semantic ${issues.length === 1 ? 'issue' : 'issues'}.`)
        } else {
          setSaveError(err.message)
        }
      } else {
        setSaveError('failed to save workflow')
      }
    } finally {
      setSaving(false)
    }
  }

  async function onRun(payload: Record<string, unknown>) {
    if (workflow === null) {
      return
    }
    setRunning(true)
    setSaveError(null)
    try {
      const run = await api.triggerRun(workflow.id, payload)
      navigate(`/executions/${run.execution_id}`)
    } catch (err) {
      setSaveError(err instanceof ApiError ? err.message : 'failed to trigger run')
      setRunning(false)
    }
  }

  if (loading) {
    return (
      <div className="flex h-screen items-center justify-center">
        <Spinner />
      </div>
    )
  }
  if (error !== null || workflow === null) {
    return (
      <div className="p-8">
        <ErrorBanner message={error ?? 'workflow not found'} />
        <Link to="/workflows" className="mt-4 inline-block text-sm text-indigo-400 hover:text-indigo-300">
          Back to workflows
        </Link>
      </div>
    )
  }

  return (
    <div className="editor-shell">
      <header className="editor-topbar">
        <div className="editor-identity">
          <Link to="/workflows" className="editor-back"><Icon name="arrowLeft" size={15} /> Workflows</Link>
          <span className="editor-divider" />
          <button ref={paletteButtonRef} type="button" className="icon-button editor-mobile-toggle" onClick={() => { setPaletteOpen((open) => !open); setInspectorOpen(false) }} aria-label="Toggle node palette" aria-expanded={paletteOpen} aria-controls="node-palette"><Icon name="grid" size={15} /></button>
          <input
            value={name}
            disabled={!canWrite}
            onChange={(event) => setName(event.target.value)}
            className="editor-name"
            aria-label="workflow name"
          />
          {workflow !== null && <Badge>v{workflow.version}</Badge>}
          {workflow?.webhook_enabled === true && <Badge color="indigo">webhook</Badge>}
        </div>
        <div className="editor-actions">
          {canWrite && <div className="editor-history-actions" aria-label="Editor history">
            <Button variant="ghost" onClick={undo} disabled={!canUndo} title="Undo (Ctrl/Cmd+Z)">Undo</Button>
            <Button variant="ghost" onClick={redo} disabled={!canRedo} title="Redo (Shift+Ctrl/Cmd+Z)">Redo</Button>
          </div>}
          <Button variant="ghost" onClick={() => setTransferOpen(true)} title="Import or export workflow JSON">JSON</Button>
          <Button variant="ghost" onClick={() => { setSettingsOpen(true); void loadWorkflows() }} title="Workflow settings"><Icon name="settings" size={13} /> Settings</Button>
          <span className={`save-state${dirty ? ' dirty' : ''}`}><span className="save-state-dot" /> {saving ? 'Saving…' : dirty ? 'Unsaved changes' : 'Saved'}</span>
          <button ref={inspectorButtonRef} type="button" className="icon-button editor-mobile-toggle" onClick={() => { setInspectorOpen((open) => !open); setPaletteOpen(false) }} aria-label="Toggle inspector" aria-expanded={inspectorOpen} aria-controls="node-inspector"><Icon name="settings" size={15} /></button>
          {canExecute && (
            <Button
              variant="secondary"
              onClick={() => setRunDialogOpen(true)}
              disabled={running || dirty || !graphValid}
              title={!graphValid ? 'Resolve graph errors before running' : dirty ? 'Save this version before running it' : undefined}
            >
              {running ? <Spinner label="Starting execution" /> : <><Icon name="run" size={13} /> Run</>}
            </Button>
          )}
          {canWrite && (
            <Button onClick={() => void onSave()} disabled={!dirty || saving || !graphValid} title={!graphValid ? 'Resolve graph errors before saving' : undefined}>
              {saving ? <Spinner label="Saving workflow" /> : 'Save'}
            </Button>
          )}
        </div>
      </header>

      <div className="editor-workspace">
        {(paletteOpen || inspectorOpen) && <button type="button" className="editor-drawer-backdrop" aria-label="Close editor panel" onClick={() => { setPaletteOpen(false); setInspectorOpen(false) }} />}
        <aside ref={palettePanelRef} id="node-palette" tabIndex={-1} className={`editor-panel editor-panel-left${paletteOpen ? ' mobile-open' : ''}`}>
          <NodePalette manifests={manifests} disabled={!canWrite} onAdd={addNode} />
        </aside>

        <div className="editor-canvas">
          <div className={`canvas-status${!graphValid ? ' has-errors' : ''}`}><span /> Deployment · v{workflow.version} · {flowNodes.length} nodes · {flowEdges.length} routes</div>
          {graphIssues.length > 0 && (
            <div className={`graph-validation${!graphValid ? ' has-errors' : ''}`} role="status">
              <div className="graph-validation-title"><Icon name={!graphValid ? 'activity' : 'help'} size={14} /><strong>{!graphValid ? `${blockingIssues.length} graph error${blockingIssues.length === 1 ? '' : 's'}` : 'Graph advisory'}</strong></div>
              {graphIssues.slice(0, 3).map((issue, index) => (
                <button
                  type="button"
                  key={`${issue.code}-${'edgeId' in issue ? issue.edgeId : 'nodeId' in issue ? issue.nodeId : index}`}
                  onClick={() => {
                    if ('edgeId' in issue && issue.edgeId !== undefined) setSelection({ kind: 'edge', id: issue.edgeId })
                    if ('nodeId' in issue && issue.nodeId !== undefined) setSelection({ kind: 'node', id: issue.nodeId })
                    setInspectorOpen(true)
                  }}
                >{issue.message}</button>
              ))}
            </div>
          )}
          <ReactFlow
            nodes={renderedNodes}
            edges={renderedEdges}
            nodeTypes={nodeTypes}
            edgeTypes={edgeTypes}
            onNodesChange={onNodesChange}
            onEdgesChange={onEdgesChange}
            onConnect={onConnect}
            onSelectionChange={onSelectionChange}
            nodesConnectable={canWrite}
            nodesDraggable={canWrite}
            proOptions={{ hideAttribution: true }}
            fitView
            fitViewOptions={{ padding: 0.2 }}
            colorMode="dark"
            className="workflow-canvas"
          >
            <Background variant={BackgroundVariant.Dots} gap={24} size={1} color="#20302b" />
            <Controls />
          </ReactFlow>
        </div>

        <aside ref={inspectorPanelRef} id="node-inspector" tabIndex={-1} className={`editor-panel editor-panel-right${inspectorOpen ? ' mobile-open' : ''}`}>
          {saveError !== null && (
            <div className="mb-4">
              <ErrorBanner message={saveError} />
            </div>
          )}
          {selectedNode !== undefined ? (
            <>
              <div className="inspector-intro"><p className="eyebrow">Node inspector</p><h2>{selectedNode.data.label}</h2></div>
              <ValidationIssueList issues={graphIssues.filter((issue) => 'nodeId' in issue && issue.nodeId === selectedNode.id)} />
              <NodeConfigPanel
                label={selectedNode.data.label}
                nodeType={selectedNode.data.nodeType}
                config={selectedNode.data.config}
                manifest={manifests.find(
                  (manifest) => manifest.node_type === selectedNode.data.nodeType,
                )}
                credentials={credentials}
                workflows={workflow === null ? allWorkflows : allWorkflows.filter((option) => option.id !== workflow.id)}
                readOnly={!canWrite}
                inboundCount={topology.inboundCount.get(selectedNode.id) ?? 0}
                joinPolicy={selectedNode.data.joinPolicy ?? 'all'}
                joinThreshold={selectedNode.data.joinThreshold ?? null}
                onRename={(next) => renameNode(selectedNode.id, next)}
                onConfigChange={(next) => setNodeConfig(selectedNode.id, next)}
                onJoinChange={(policy, threshold) => setNodeJoin(selectedNode.id, policy, threshold)}
              />
            </>
          ) : selectedEdge !== undefined ? (
            <><div className="inspector-intro"><p className="eyebrow">Connection inspector</p><h2>Route data</h2></div>
              <ValidationIssueList issues={graphIssues.filter((issue) => 'edgeId' in issue && issue.edgeId === selectedEdge.id)} />
              <EdgeConfigPanel
                condition={selectedEdge.data?.condition ?? null}
                dataKey={selectedEdge.data?.data_key ?? null}
                targetPort={selectedEdge.data?.input_key ?? null}
                aggregation={selectedEdge.data?.aggregation ?? null}
                sourceOutputs={selectedSource?.data.outputPorts ?? ['output']}
                targetInputs={selectedTarget?.data.inputPorts ?? ['input']}
                loop={selectedEdge.data?.loop ?? null}
                closesCycle={topology.loopRegions.some((region) => region.edgeId === selectedEdge.id && region.nodeIds.size > 0)}
                readOnly={!canWrite}
                onChange={(patch) => setEdgeData(selectedEdge.id, patch)}
                onDelete={deleteSelected}
              /></>
          ) : (
            <><div className="inspector-intro"><p className="eyebrow">Inspector</p><h2>Nothing selected</h2></div><InspectorEmpty /></>
          )}
        </aside>
      </div>

      {transferOpen && (
        <WorkflowTransferDialog
          workflowName={name}
          draftJson={draftJson}
          onImport={importDraft}
          onClose={() => setTransferOpen(false)}
        />
      )}

      {versionConflict !== null && (
        <Modal title="Workflow version conflict" onClose={() => setVersionConflict(null)} dismissible={!reloadingVersion}>
          <div className="conflict-dialog-copy">
            <p><strong>Your local draft is still intact.</strong> The server moved from expected v{versionConflict.expected}{versionConflict.actual === undefined ? '' : ` to v${versionConflict.actual}`} while you were editing.</p>
            <p>Export the local draft before reloading if you may need to merge it. Reloading replaces the editor with the current server version.</p>
          </div>
          <div className="conflict-actions">
            <Button variant="ghost" onClick={() => setVersionConflict(null)} disabled={reloadingVersion}>Keep editing</Button>
            <Button variant="secondary" onClick={() => downloadWorkflowDraft(name, draftJson)} disabled={reloadingVersion}>Export local draft</Button>
            <Button variant="danger" onClick={() => void reloadServerVersion()} disabled={reloadingVersion}>{reloadingVersion ? <Spinner label="Reloading server version" /> : 'Reload server version'}</Button>
          </div>
        </Modal>
      )}

      {settingsOpen && workflow !== null && (
        <WorkflowSettingsDrawer
          workflowId={workflow.id}
          webhookSecret={webhookSecret}
          onWebhookSecretChange={setWebhookSecret}
          maxDurationSeconds={maxDurationSeconds}
          onMaxDurationSecondsChange={setMaxDurationSeconds}
          errorWorkflowId={errorWorkflowId}
          onErrorWorkflowIdChange={setErrorWorkflowId}
          otherWorkflows={allWorkflows.filter((option) => option.id !== workflow.id)}
          saving={saving}
          saveError={saveError}
          readOnly={!canWrite}
          onClose={() => setSettingsOpen(false)}
          onSave={onSave}
        />
      )}

      {runDialogOpen && workflow !== null && (
        <RunWorkflowDialog
          workflowName={workflow.name}
          onClose={() => setRunDialogOpen(false)}
          onRun={onRun}
        />
      )}
    </div>
  )
}

export function WorkflowEditorPage() {
  return (
    <ReactFlowProvider>
      <WorkflowEditor />
    </ReactFlowProvider>
  )
}
