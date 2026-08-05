import {
  applyEdgeChanges,
  applyNodeChanges,
  Background,
  BackgroundVariant,
  Controls,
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
import type { NodeManifestRead, WorkflowRead } from '../api/types'
import { Badge, Button, ErrorBanner, Spinner } from '../components/ui'
import {
  EdgeConfigPanel,
  InspectorEmpty,
  NodeConfigPanel,
} from '../components/editor/NodeConfigPanel'
import { NodePalette } from '../components/editor/NodePalette'
import { RunWorkflowDialog } from '../components/editor/RunWorkflowDialog'
import { WorkflowNode } from '../components/editor/WorkflowNode'
import type {
  WorkflowEdgeData,
  WorkflowFlowEdge,
  WorkflowFlowNode,
} from '../components/editor/WorkflowNode'
import { canonicalDefinition, definitionFromFlow } from '../lib/definition'
import { layoutWorkflow } from '../lib/layout'
import { useAuth } from '../store/auth'

type Selection = { kind: 'node' | 'edge'; id: string } | null

function WorkflowEditor() {
  const { workflowId } = useParams<{ workflowId: string }>()
  const navigate = useNavigate()
  const rf = useReactFlow()
  const rfRef = useRef(rf)
  rfRef.current = rf

  const hasPermission = useAuth((state) => state.hasPermission)
  const canWrite = hasPermission('workflow.write')
  const canExecute = hasPermission('workflow.execute')

  const [workflow, setWorkflow] = useState<WorkflowRead | null>(null)
  const [manifests, setManifests] = useState<NodeManifestRead[]>([])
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
  const [running, setRunning] = useState(false)
  const [runDialogOpen, setRunDialogOpen] = useState(false)

  const nodeTypes = useMemo(() => ({ workflow: WorkflowNode }), [])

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
        const [loaded, registry] = await Promise.all([
          api.getWorkflow(id),
          api.listNodes(),
        ])
        if (cancelled) {
          return
        }
        const positions = layoutWorkflow(loaded.nodes, loaded.edges)
        const nodes: WorkflowFlowNode[] = loaded.nodes.map((node) => ({
          id: node.id,
          type: 'workflow',
          position: positions[node.id] ?? { x: 0, y: 0 },
          data: {
            label: node.name,
            nodeType: node.node_type,
            config: node.config,
            onDelete: () => removeNode(node.id),
          },
        }))
        const edges: WorkflowFlowEdge[] = loaded.edges.map((edge) => ({
          id: edge.id,
          source: edge.source,
          target: edge.target,
          data: { condition: edge.condition, data_key: edge.data_key },
        }))
        setWorkflow(loaded)
        setManifests(registry)
        setFlowNodes(nodes)
        setFlowEdges(edges)
        setName(loaded.name)
        setDescription(loaded.description ?? '')
        setSavedGraph(canonicalDefinition(nodes, edges))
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
    const edge: WorkflowFlowEdge = {
      id: crypto.randomUUID(),
      source: connection.source,
      target: connection.target,
      data: { condition: null, data_key: null },
    }
    setFlowEdges((edges) => [...edges, edge])
  }, [])

  const onSelectionChange = useCallback(
    (params: OnSelectionChangeParams<WorkflowFlowNode, WorkflowFlowEdge>) => {
      if (params.nodes.length > 0) {
        setSelection({ kind: 'node', id: params.nodes[0]?.id ?? '' })
      } else if (params.edges.length > 0) {
        setSelection({ kind: 'edge', id: params.edges[0]?.id ?? '' })
      } else {
        setSelection(null)
      }
    },
    [],
  )

  const addNode = useCallback(
    (nodeType: string, displayName: string) => {
      const id = crypto.randomUUID()
      const position = rf.screenToFlowPosition({
        x: window.innerWidth / 2,
        y: window.innerHeight / 2,
      })
      const node: WorkflowFlowNode = {
        id,
        type: 'workflow',
        position,
        data: { label: displayName, nodeType, config: {}, onDelete: () => removeNode(id) },
      }
      setFlowNodes((nodes) => [...nodes, node])
      setSelection({ kind: 'node', id })
    },
    [rf, removeNode],
  )

  function renameNode(id: string, label: string) {
    setFlowNodes((nodes) =>
      nodes.map((node) => (node.id === id ? { ...node, data: { ...node.data, label } } : node)),
    )
  }

  function setNodeConfig(id: string, config: Record<string, unknown>) {
    setFlowNodes((nodes) =>
      nodes.map((node) => (node.id === id ? { ...node, data: { ...node.data, config } } : node)),
    )
  }

  function setEdgeData(id: string, patch: Partial<WorkflowEdgeData>) {
    setFlowEdges((edges) =>
      edges.map((edge) =>
        edge.id === id ? { ...edge, data: { condition: null, data_key: null, ...edge.data, ...patch } } : edge,
      ),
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

  async function onSave() {
    if (workflow === null) {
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
      })
      setWorkflow(updated)
      setSavedGraph(canonicalDefinition(flowNodes, flowEdges))
    } catch (err) {
      setSaveError(err instanceof ApiError ? err.message : 'failed to save workflow')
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
    <div className="flex h-screen flex-col">
      <header className="flex items-center justify-between gap-4 border-b border-slate-800 px-6 py-3">
        <div className="flex items-center gap-4">
          <Link
            to="/workflows"
            className="text-sm text-slate-400 hover:text-slate-200"
          >
            Workflows
          </Link>
          <input
            value={name}
            disabled={!canWrite}
            onChange={(event) => setName(event.target.value)}
            className="w-56 rounded-md border border-slate-700 bg-slate-900 px-3 py-1.5 text-sm font-medium text-slate-100 outline-none focus:border-indigo-500 disabled:border-transparent disabled:bg-transparent disabled:px-1 disabled:py-0"
            aria-label="workflow name"
          />
          {workflow !== null && <Badge>v{workflow.version}</Badge>}
          {workflow?.webhook_enabled === true && <Badge color="indigo">webhook</Badge>}
        </div>
        <div className="flex items-center gap-2">
          {canExecute && (
            <Button
              variant="secondary"
              onClick={() => setRunDialogOpen(true)}
              disabled={running}
            >
              {running ? <Spinner /> : 'Run'}
            </Button>
          )}
          {canWrite && (
            <Button onClick={() => void onSave()} disabled={!dirty || saving}>
              {saving ? <Spinner /> : 'Save'}
            </Button>
          )}
        </div>
      </header>

      <div className="flex flex-1 overflow-hidden">
        <aside className="w-56 overflow-y-auto border-r border-slate-800 bg-slate-900/40 py-3">
          <NodePalette manifests={manifests} disabled={!canWrite} onAdd={addNode} />
        </aside>

        <div className="relative flex-1">
          <ReactFlow
            nodes={flowNodes}
            edges={flowEdges}
            nodeTypes={nodeTypes}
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
            className="bg-slate-950"
          >
            <Background variant={BackgroundVariant.Dots} gap={24} size={1} color="#1e293b" />
            <Controls />
          </ReactFlow>
        </div>

        <aside className="w-96 overflow-y-auto border-l border-slate-800 bg-slate-900/40 p-4">
          {saveError !== null && (
            <div className="mb-4">
              <ErrorBanner message={saveError} />
            </div>
          )}
          {selectedNode !== undefined ? (
            <NodeConfigPanel
              label={selectedNode.data.label}
              nodeType={selectedNode.data.nodeType}
              config={selectedNode.data.config}
              readOnly={!canWrite}
              onRename={(next) => renameNode(selectedNode.id, next)}
              onConfigChange={(next) => setNodeConfig(selectedNode.id, next)}
            />
          ) : selectedEdge !== undefined ? (
            <EdgeConfigPanel
              condition={selectedEdge.data?.condition ?? null}
              dataKey={selectedEdge.data?.data_key ?? null}
              readOnly={!canWrite}
              onChange={(patch) => setEdgeData(selectedEdge.id, patch)}
            />
          ) : (
            <InspectorEmpty onDelete={deleteSelected} />
          )}
        </aside>
      </div>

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
