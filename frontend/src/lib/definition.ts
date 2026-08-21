import type { EdgeModel, NodeModel } from '../api/types'

export function definitionFromFlow(
  flowNodes: readonly { id: string; data: { label: string; nodeType: string; config: Record<string, unknown>; joinPolicy?: 'all' | 'any' | 'quorum'; joinThreshold?: number | null } }[],
  flowEdges: readonly { id: string; source: string; target: string; data?: { condition?: string | null; data_key?: string | null; input_key?: string | null; aggregation?: 'list' | null; loop?: { max_iterations: number } | null } }[],
): { nodes: NodeModel[]; edges: EdgeModel[] } {
  const nodes: NodeModel[] = flowNodes.map((node) => ({
    id: node.id,
    node_type: node.data.nodeType,
    name: node.data.label,
    config: node.data.config ?? {},
    join_policy: node.data.joinPolicy ?? 'all',
    join_threshold: node.data.joinPolicy === 'quorum' ? (node.data.joinThreshold ?? null) : null,
  }))
  const edges: EdgeModel[] = flowEdges.map((edge) => ({
    id: edge.id,
    source: edge.source,
    target: edge.target,
    condition: edge.data?.condition ?? null,
    data_key: edge.data?.data_key ?? null,
    input_key: edge.data?.input_key ?? null,
    aggregation: edge.data?.aggregation ?? null,
    loop: edge.data?.loop ?? null,
  }))
  return { nodes, edges }
}

export function canonicalDefinition(
  flowNodes: readonly { id: string; data: { label: string; nodeType: string; config: Record<string, unknown>; joinPolicy?: 'all' | 'any' | 'quorum'; joinThreshold?: number | null } }[],
  flowEdges: readonly { id: string; source: string; target: string; data?: { condition?: string | null; data_key?: string | null; input_key?: string | null; aggregation?: 'list' | null; loop?: { max_iterations: number } | null } }[],
): string {
  const { nodes, edges } = definitionFromFlow(flowNodes, flowEdges)
  const sortedNodes = [...nodes].sort((a, b) => a.id.localeCompare(b.id))
  const sortedEdges = [...edges].sort((a, b) => a.id.localeCompare(b.id))
  return JSON.stringify({ nodes: sortedNodes, edges: sortedEdges })
}
