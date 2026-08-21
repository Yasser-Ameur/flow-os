import type { EdgeModel, NodeModel } from '../api/types'
import { analyzeGraph } from './graphTopology'

export interface Point {
  x: number
  y: number
}

const NODE_WIDTH = 248
const NODE_HEIGHT = 132
const H_GAP = 54
const V_GAP = 82

export function layoutWorkflow(nodes: readonly NodeModel[], edges: readonly EdgeModel[]): Record<string, Point> {
  const ids = nodes.map((node) => node.id)
  const positions: Record<string, Point> = {}
  if (ids.length === 0) {
    return positions
  }

  const indegree = new Map<string, number>(ids.map((id) => [id, 0]))
  const out: Record<string, string[]> = Object.fromEntries(ids.map((id) => [id, []]))
  const topology = analyzeGraph(ids, edges)
  const ignored = new Set([...topology.loopEdgeIds, ...topology.feedbackEdgeIds])
  for (const edge of edges) {
    if (!(edge.source in out) || !(edge.target in out) || ignored.has(edge.id)) continue
    out[edge.source]?.push(edge.target)
    indegree.set(edge.target, (indegree.get(edge.target) ?? 0) + 1)
  }

  const layer = new Map<string, number>()
  const queue: string[] = []
  for (const id of ids) {
    if ((indegree.get(id) ?? 0) === 0) {
      layer.set(id, 0)
      queue.push(id)
    }
  }
  let head = 0
  while (head < queue.length) {
    const u = queue[head] as string
    head += 1
    for (const v of out[u] ?? []) {
      layer.set(v, Math.max(layer.get(v) ?? 0, (layer.get(u) ?? 0) + 1))
      indegree.set(v, (indegree.get(v) ?? 0) - 1)
      if (indegree.get(v) === 0) {
        queue.push(v)
      }
    }
  }
  for (const id of ids) {
    if (!layer.has(id)) {
      layer.set(id, 0)
    }
  }

  const byLayer = new Map<number, string[]>()
  for (const id of ids) {
    const depth = layer.get(id) ?? 0
    const bucket = byLayer.get(depth) ?? []
    bucket.push(id)
    byLayer.set(depth, bucket)
  }
  for (const [depth, layerIds] of byLayer) {
    layerIds.forEach((id, index) => {
      positions[id] = {
        x: index * (NODE_WIDTH + H_GAP),
        y: depth * (NODE_HEIGHT + V_GAP),
      }
    })
  }
  return positions
}
