export interface TopologyEdge {
  id: string
  source: string
  target: string
  loop?: { max_iterations: number } | null
  input_key?: string | null
  aggregation?: 'list' | null
}

export interface GraphIssue {
  severity: 'error' | 'warning'
  code:
    | 'missing_node'
    | 'self_loop'
    | 'duplicate_edge'
    | 'duplicate_input'
    | 'unbounded_cycle'
    | 'invalid_loop_limit'
    | 'orphan_loop'
    | 'overlapping_loops'
  message: string
  edgeId?: string
  nodeIds?: string[]
}

export interface LoopRegion {
  edgeId: string
  nodeIds: Set<string>
}

export interface GraphTopology {
  issues: GraphIssue[]
  feedbackEdgeIds: Set<string>
  loopEdgeIds: Set<string>
  cyclicNodeIds: Set<string>
  inboundCount: Map<string, number>
  fanInNodeIds: Set<string>
  loopRegions: LoopRegion[]
}

function reachable(
  start: string,
  goal: string,
  adjacency: ReadonlyMap<string, readonly { target: string; edgeId: string }[]>,
  skipEdgeId?: string,
): boolean {
  if (start === goal) return true
  const seen = new Set([start])
  const queue = [start]
  for (let index = 0; index < queue.length; index += 1) {
    const current = queue[index] as string
    for (const next of adjacency.get(current) ?? []) {
      if (next.edgeId === skipEdgeId || seen.has(next.target)) continue
      if (next.target === goal) return true
      seen.add(next.target)
      queue.push(next.target)
    }
  }
  return false
}

function feedbackEdges(
  nodeIds: readonly string[],
  edges: readonly TopologyEdge[],
  excluded = new Set<string>(),
): Set<string> {
  const adjacency = new Map<string, TopologyEdge[]>(nodeIds.map((id) => [id, []]))
  for (const edge of edges) {
    if (excluded.has(edge.id) || !adjacency.has(edge.source) || !adjacency.has(edge.target)) continue
    adjacency.get(edge.source)?.push(edge)
  }
  const state = new Map<string, 0 | 1 | 2>()
  const found = new Set<string>()
  function visit(id: string) {
    state.set(id, 1)
    for (const edge of adjacency.get(id) ?? []) {
      const nextState = state.get(edge.target) ?? 0
      if (nextState === 1) found.add(edge.id)
      else if (nextState === 0) visit(edge.target)
    }
    state.set(id, 2)
  }
  for (const id of nodeIds) {
    if ((state.get(id) ?? 0) === 0) visit(id)
  }
  return found
}

function loopRegion(
  edge: TopologyEdge,
  nodeIds: readonly string[],
  edges: readonly TopologyEdge[],
  excluded: ReadonlySet<string>,
): LoopRegion {
  if (edge.source === edge.target) return { edgeId: edge.id, nodeIds: new Set([edge.source]) }
  const forward = new Map<string, { target: string; edgeId: string }[]>(nodeIds.map((id) => [id, []]))
  const reverse = new Map<string, { target: string; edgeId: string }[]>(nodeIds.map((id) => [id, []]))
  for (const candidate of edges) {
    if (excluded.has(candidate.id) || !forward.has(candidate.source) || !forward.has(candidate.target)) continue
    forward.get(candidate.source)?.push({ target: candidate.target, edgeId: candidate.id })
    reverse.get(candidate.target)?.push({ target: candidate.source, edgeId: candidate.id })
  }
  const nodes = new Set<string>()
  for (const id of nodeIds) {
    if (reachable(edge.target, id, forward) && reachable(edge.source, id, reverse)) nodes.add(id)
  }
  return { edgeId: edge.id, nodeIds: nodes }
}

export function analyzeGraph(nodeIds: readonly string[], edges: readonly TopologyEdge[]): GraphTopology {
  const known = new Set(nodeIds)
  const issues: GraphIssue[] = []
  const inboundCount = new Map<string, number>(nodeIds.map((id) => [id, 0]))
  const validEdges: TopologyEdge[] = []
  const endpointPairs = new Set<string>()

  for (const edge of edges) {
    if (!known.has(edge.source) || !known.has(edge.target)) {
      issues.push({
        severity: 'error',
        code: 'missing_node',
        edgeId: edge.id,
        message: 'Connection references a node that is no longer in this workflow.',
      })
      continue
    }
    validEdges.push(edge)
    if (edge.loop == null) inboundCount.set(edge.target, (inboundCount.get(edge.target) ?? 0) + 1)
    if (edge.source === edge.target) {
      issues.push({
        severity: 'error',
        code: 'self_loop',
        edgeId: edge.id,
        message: 'A loop needs distinct entry and exit nodes; self-connections are not supported.',
      })
    }
    const pair = `${edge.source}\u0000${edge.target}`
    if (endpointPairs.has(pair)) {
      issues.push({
        severity: 'error',
        code: 'duplicate_edge',
        edgeId: edge.id,
        message: 'Only one connection is allowed between the same source and target nodes.',
      })
    }
    endpointPairs.add(pair)
  }

  const deliveries = new Map<string, TopologyEdge[]>()
  for (const edge of validEdges) {
    const input = edge.input_key ?? edge.source
    const key = `${edge.target}\u0000${input}`
    const group = deliveries.get(key) ?? []
    group.push(edge)
    deliveries.set(key, group)
  }
  for (const group of deliveries.values()) {
    if (group.length < 2 || group.every((edge) => edge.aggregation === 'list')) continue
    issues.push({
      severity: 'error',
      code: 'duplicate_input',
      edgeId: group.at(-1)?.id,
      message: `Multiple routes deliver input ${group[0]?.input_key ?? group[0]?.source ?? ''}; set every delivery to collect as a list.`,
    })
  }

  const loopEdgeIds = new Set(validEdges.filter((edge) => edge.loop != null).map((edge) => edge.id))
  const feedbackEdgeIds = feedbackEdges(nodeIds, validEdges, loopEdgeIds)
  for (const edgeId of feedbackEdgeIds) {
    issues.push({
      severity: 'error',
      code: 'unbounded_cycle',
      edgeId,
      message: 'Cycle has no declared loop edge. Mark its feedback connection as a bounded loop.',
    })
  }

  const residualAdjacency = new Map<string, { target: string; edgeId: string }[]>(nodeIds.map((id) => [id, []]))
  for (const edge of validEdges) {
    if (!loopEdgeIds.has(edge.id)) residualAdjacency.get(edge.source)?.push({ target: edge.target, edgeId: edge.id })
  }

  for (const edge of validEdges) {
    if (edge.loop == null) continue
    if (!Number.isInteger(edge.loop.max_iterations) || edge.loop.max_iterations < 1 || edge.loop.max_iterations > 1000) {
      issues.push({
        severity: 'error',
        code: 'invalid_loop_limit',
        edgeId: edge.id,
        message: 'Loop limit must be a whole number from 1 to 1,000 and includes the initial pass.',
      })
    }
    if (edge.source !== edge.target && !reachable(edge.target, edge.source, residualAdjacency)) {
      issues.push({
        severity: 'error',
        code: 'orphan_loop',
        edgeId: edge.id,
        message: 'This loop edge does not return to its source through the forward graph.',
      })
    }
  }

  const loopRegions = validEdges
    .filter((edge) => edge.loop != null)
    .map((edge) => loopRegion(edge, nodeIds, validEdges, loopEdgeIds))
  for (let left = 0; left < loopRegions.length; left += 1) {
    for (let right = left + 1; right < loopRegions.length; right += 1) {
      const a = loopRegions[left] as LoopRegion
      const b = loopRegions[right] as LoopRegion
      const overlap = [...a.nodeIds].filter((id) => b.nodeIds.has(id))
      if (overlap.length > 0) {
        issues.push({
          severity: 'error',
          code: 'overlapping_loops',
          edgeId: b.edgeId,
          nodeIds: overlap,
          message: 'Loop regions overlap. This runtime supports independent loop regions only.',
        })
      }
    }
  }

  const cyclicNodeIds = new Set<string>()
  for (const edge of validEdges) {
    if (loopEdgeIds.has(edge.id) || feedbackEdgeIds.has(edge.id)) {
      cyclicNodeIds.add(edge.source)
      cyclicNodeIds.add(edge.target)
    }
  }
  const fanInNodeIds = new Set(
    [...inboundCount].filter(([, count]) => count > 1).map(([id]) => id),
  )
  return { issues, feedbackEdgeIds, loopEdgeIds, cyclicNodeIds, inboundCount, fanInNodeIds, loopRegions }
}
