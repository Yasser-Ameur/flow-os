import type { NodeManifestRead } from '../api/types'
import { nodeConfigState } from '../components/editor/nodeVisual'
import { analyzePortBindings } from '../components/editor/ports'
import { analyzeGraph } from './graphTopology'
import type { WorkflowDraft } from './workflowDraft'

export function validateWorkflowDraftForImport(
  draft: WorkflowDraft,
  manifests: readonly NodeManifestRead[],
): string[] {
  const topology = analyzeGraph(draft.nodes.map((node) => node.id), draft.edges)
  const portBindings = analyzePortBindings(draft.nodes, draft.edges, manifests)
  const issues = [
    ...topology.issues.filter((issue) => issue.severity === 'error').map((issue) => issue.message),
    ...portBindings.issues.map((issue) => issue.message),
  ]
  for (const node of draft.nodes) {
    const manifest = manifests.find((candidate) => candidate.node_type === node.node_type)
    if (manifest === undefined) {
      issues.push(`${node.name}: unknown node type ${node.node_type}; install its plugin before importing.`)
      continue
    }
    const config = nodeConfigState(manifest, node.config)
    if (config.state !== 'neutral') issues.push(`${node.name}: ${config.label.replace('Config · ', 'configuration ')}.`)
    if (node.join_policy === 'quorum') {
      const inbound = topology.inboundCount.get(node.id) ?? 0
      if (node.join_threshold == null || node.join_threshold > inbound) {
        issues.push(`${node.name}: quorum threshold must be between 1 and ${inbound}.`)
      }
    }
  }
  return [...new Set(issues)]
}
