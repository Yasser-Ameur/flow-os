import type { NodeManifestRead } from '../../api/types'

export type PortDirection = 'input' | 'output'

export function semanticPorts(
  manifest: NodeManifestRead | undefined,
  direction: PortDirection,
): string[] {
  const declared = direction === 'input' ? manifest?.input_keys : manifest?.output_keys
  const unique = [...new Set((declared ?? []).map((key) => key.trim()).filter(Boolean))]
  return unique.length > 0 ? unique : [direction]
}

export function portHandle(direction: PortDirection, name: string): string {
  return `${direction}:${encodeURIComponent(name)}`
}

export function portName(handle: string | null | undefined): string | null {
  if (handle == null) return null
  const split = handle.indexOf(':')
  if (split < 0) return null
  try {
    return decodeURIComponent(handle.slice(split + 1))
  } catch {
    return handle.slice(split + 1)
  }
}

export function outputDataKey(handle: string | null | undefined): string | null {
  const name = portName(handle)
  return name == null || name === 'output' || name === '*' ? null : name
}

export interface PortBindingIssue {
  severity: 'error'
  code: 'invalid_source_port' | 'invalid_target_port'
  message: string
  edgeId: string
  nodeId: string
}

export interface PortBindingAnalysis {
  issues: PortBindingIssue[]
  invalidInputs: Map<string, string[]>
  invalidOutputs: Map<string, string[]>
}

export function analyzePortBindings(
  nodes: readonly { id: string; node_type: string }[],
  edges: readonly { id: string; source: string; target: string; data_key?: string | null; input_key?: string | null }[],
  manifests: readonly NodeManifestRead[],
): PortBindingAnalysis {
  const nodeById = new Map(nodes.map((node) => [node.id, node]))
  const manifestByType = new Map(manifests.map((manifest) => [manifest.node_type, manifest]))
  const invalidInputs = new Map<string, string[]>()
  const invalidOutputs = new Map<string, string[]>()
  const issues: PortBindingIssue[] = []

  function record(target: Map<string, string[]>, nodeId: string, port: string) {
    const ports = target.get(nodeId) ?? []
    if (!ports.includes(port)) ports.push(port)
    target.set(nodeId, ports)
  }

  for (const edge of edges) {
    const source = nodeById.get(edge.source)
    const sourceManifest = source === undefined ? undefined : manifestByType.get(source.node_type)
    if (
      edge.data_key != null
      && sourceManifest !== undefined
      && !sourceManifest.output_keys.includes('*')
      && !sourceManifest.output_keys.includes(edge.data_key)
    ) {
      record(invalidOutputs, edge.source, edge.data_key)
      issues.push({
        severity: 'error',
        code: 'invalid_source_port',
        edgeId: edge.id,
        nodeId: edge.source,
        message: `Persisted output ${edge.data_key} is not declared by ${sourceManifest.display_name}.`,
      })
    }
    const target = nodeById.get(edge.target)
    const targetManifest = target === undefined ? undefined : manifestByType.get(target.node_type)
    if (
      edge.input_key != null
      && targetManifest !== undefined
      && !targetManifest.input_keys.includes('*')
      && !targetManifest.input_keys.includes(edge.input_key)
    ) {
      record(invalidInputs, edge.target, edge.input_key)
      issues.push({
        severity: 'error',
        code: 'invalid_target_port',
        edgeId: edge.id,
        nodeId: edge.target,
        message: `Persisted input ${edge.input_key} is not declared by ${targetManifest.display_name}.`,
      })
    }
  }
  return { issues, invalidInputs, invalidOutputs }
}
