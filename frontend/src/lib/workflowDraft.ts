import type { EdgeModel, NodeModel } from '../api/types'
import { definitionFromFlow } from './definition'

export interface WorkflowDraft {
  format: 'flowos.workflow-draft'
  format_version: 1
  name: string
  description: string | null
  nodes: NodeModel[]
  edges: EdgeModel[]
  editor: { positions: Record<string, { x: number; y: number }> }
}

export type DraftParseResult =
  | { ok: true; draft: WorkflowDraft }
  | { ok: false; issues: string[] }

export function downloadWorkflowDraft(name: string, json: string): void {
  const blob = new Blob([json], { type: 'application/json' })
  const url = URL.createObjectURL(blob)
  const link = document.createElement('a')
  link.href = url
  link.download = `${name.trim().replace(/[^a-z0-9._-]+/gi, '-').replace(/^-|-$/g, '') || 'workflow'}.flowos.json`
  document.body.append(link)
  link.click()
  link.remove()
  URL.revokeObjectURL(url)
}

function object(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === 'object' && !Array.isArray(value)
}

export function exportWorkflowDraft(
  name: string,
  description: string,
  flowNodes: readonly { id: string; position: { x: number; y: number }; data: { label: string; nodeType: string; config: Record<string, unknown>; joinPolicy?: 'all' | 'any' | 'quorum'; joinThreshold?: number | null } }[],
  flowEdges: readonly { id: string; source: string; target: string; data?: { condition?: string | null; data_key?: string | null; input_key?: string | null; aggregation?: 'list' | null; loop?: { max_iterations: number } | null } }[],
): string {
  const definition = definitionFromFlow(flowNodes, flowEdges)
  const draft: WorkflowDraft = {
    format: 'flowos.workflow-draft',
    format_version: 1,
    name,
    description: description.trim() || null,
    ...definition,
    editor: { positions: Object.fromEntries(flowNodes.map((node) => [node.id, node.position])) },
  }
  return JSON.stringify(draft, null, 2)
}

export function parseWorkflowDraft(text: string): DraftParseResult {
  let raw: unknown
  try {
    raw = JSON.parse(text)
  } catch {
    return { ok: false, issues: ['JSON is not valid.'] }
  }
  if (!object(raw)) return { ok: false, issues: ['Draft must be a JSON object.'] }
  const issues: string[] = []
  if (raw.format !== undefined && raw.format !== 'flowos.workflow-draft') issues.push('Unsupported draft format.')
  if (raw.format_version !== undefined && raw.format_version !== 1) issues.push('Unsupported draft format version.')
  if (typeof raw.name !== 'string' || raw.name.trim() === '') issues.push('Workflow name is required.')
  if (raw.description != null && typeof raw.description !== 'string') issues.push('Workflow description must be text or null.')
  if (!Array.isArray(raw.nodes) || raw.nodes.length === 0) issues.push('Draft must contain at least one node.')
  if (!Array.isArray(raw.edges)) issues.push('Draft edges must be an array.')

  const nodes: NodeModel[] = []
  if (Array.isArray(raw.nodes)) raw.nodes.forEach((candidate, index) => {
    if (!object(candidate)) { issues.push(`Node ${index + 1} must be an object.`); return }
    if (typeof candidate.id !== 'string' || candidate.id === '') issues.push(`Node ${index + 1} has no valid id.`)
    if (typeof candidate.node_type !== 'string' || candidate.node_type === '') issues.push(`Node ${index + 1} has no node_type.`)
    if (typeof candidate.name !== 'string' || candidate.name.trim() === '') issues.push(`Node ${index + 1} has no name.`)
    if (!object(candidate.config)) issues.push(`Node ${index + 1} config must be an object.`)
    const join = candidate.join_policy ?? 'all'
    if (!['all', 'any', 'quorum'].includes(String(join))) issues.push(`Node ${index + 1} has an invalid join_policy.`)
    const threshold = candidate.join_threshold
    if (join === 'quorum' && (!Number.isInteger(threshold) || Number(threshold) < 1)) issues.push(`Node ${index + 1} needs a positive quorum threshold.`)
    if (join !== 'quorum' && threshold != null) issues.push(`Node ${index + 1} can only set join_threshold for a quorum join.`)
    if (typeof candidate.id === 'string' && typeof candidate.node_type === 'string' && typeof candidate.name === 'string' && object(candidate.config)) {
      nodes.push({
        id: candidate.id,
        node_type: candidate.node_type,
        name: candidate.name,
        config: candidate.config,
        join_policy: join as NodeModel['join_policy'],
        join_threshold: join === 'quorum' ? Number(threshold) : null,
      })
    }
  })
  const nodeIds = nodes.map((node) => node.id)
  if (new Set(nodeIds).size !== nodeIds.length) issues.push('Node ids must be unique.')

  const edges: EdgeModel[] = []
  if (Array.isArray(raw.edges)) raw.edges.forEach((candidate, index) => {
    if (!object(candidate)) { issues.push(`Edge ${index + 1} must be an object.`); return }
    if (typeof candidate.id !== 'string' || candidate.id === '') issues.push(`Edge ${index + 1} has no valid id.`)
    if (typeof candidate.source !== 'string' || typeof candidate.target !== 'string') issues.push(`Edge ${index + 1} needs source and target ids.`)
    if (candidate.condition != null && typeof candidate.condition !== 'string') issues.push(`Edge ${index + 1} condition must be text or null.`)
    if (candidate.data_key != null && typeof candidate.data_key !== 'string') issues.push(`Edge ${index + 1} data_key must be text or null.`)
    if (candidate.input_key != null && typeof candidate.input_key !== 'string') issues.push(`Edge ${index + 1} input_key must be text or null.`)
    if (candidate.aggregation != null && candidate.aggregation !== 'list') issues.push(`Edge ${index + 1} aggregation must be "list" or null.`)
    const loop = candidate.loop
    if (loop != null && (!object(loop) || !Number.isInteger(loop.max_iterations) || Number(loop.max_iterations) < 1 || Number(loop.max_iterations) > 1000)) {
      issues.push(`Edge ${index + 1} loop limit must be a whole number from 1 to 1,000.`)
    }
    if (typeof candidate.id === 'string' && typeof candidate.source === 'string' && typeof candidate.target === 'string') {
      edges.push({
        id: candidate.id,
        source: candidate.source,
        target: candidate.target,
        condition: typeof candidate.condition === 'string' ? candidate.condition : null,
        data_key: typeof candidate.data_key === 'string' ? candidate.data_key : null,
        input_key: typeof candidate.input_key === 'string' ? candidate.input_key : null,
        aggregation: candidate.aggregation === 'list' ? 'list' : null,
        loop: object(loop) && Number.isInteger(loop.max_iterations) ? { max_iterations: Number(loop.max_iterations) } : null,
      })
    }
  })
  const edgeIds = edges.map((edge) => edge.id)
  if (new Set(edgeIds).size !== edgeIds.length) issues.push('Edge ids must be unique.')

  const positions: Record<string, { x: number; y: number }> = {}
  if (object(raw.editor) && object(raw.editor.positions)) {
    for (const [id, position] of Object.entries(raw.editor.positions)) {
      if (object(position) && typeof position.x === 'number' && typeof position.y === 'number' && Number.isFinite(position.x) && Number.isFinite(position.y)) {
        positions[id] = { x: position.x, y: position.y }
      }
    }
  }
  if (issues.length > 0) return { ok: false, issues }
  return {
    ok: true,
    draft: {
      format: 'flowos.workflow-draft',
      format_version: 1,
      name: raw.name as string,
      description: typeof raw.description === 'string' ? raw.description : null,
      nodes,
      edges,
      editor: { positions },
    },
  }
}
