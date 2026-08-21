import type { ExecutionRead, WorkflowRead } from '../api/types'
import { parseWorkflowDraft } from './workflowDraft'

export interface ExecutionWorkflowEvidence {
  workflow: WorkflowRead
  source: 'snapshot' | 'legacy-current'
  version: number
}

export function resolveExecutionWorkflow(
  execution: ExecutionRead,
  legacyCurrent: WorkflowRead | null,
): ExecutionWorkflowEvidence | null {
  const snapshot = execution.workflow_snapshot ?? null
  if (snapshot !== null && Object.keys(snapshot).length > 0) {
    const parsed = parseWorkflowDraft(JSON.stringify(snapshot))
    const snapshotVersion = typeof snapshot.version === 'number' && Number.isInteger(snapshot.version)
      ? snapshot.version
      : execution.workflow_version
    if (parsed.ok && snapshotVersion != null) {
      return {
        workflow: {
          id: typeof snapshot.id === 'string' ? snapshot.id : execution.workflow_id,
          name: parsed.draft.name,
          version: snapshotVersion,
          description: parsed.draft.description,
          nodes: parsed.draft.nodes,
          edges: parsed.draft.edges,
          webhook_enabled: snapshot.webhook_enabled === true,
        },
        source: 'snapshot',
        version: execution.workflow_version ?? snapshotVersion,
      }
    }
  }
  if (legacyCurrent === null) return null
  return {
    workflow: legacyCurrent,
    source: 'legacy-current',
    version: execution.workflow_version ?? legacyCurrent.version,
  }
}
