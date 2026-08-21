import { describe, expect, it } from 'vitest'

import type { ExecutionRead, WorkflowRead } from '../api/types'
import { resolveExecutionWorkflow } from './executionWorkflow'

const current: WorkflowRead = { id: 'flow', name: 'Current', version: 9, description: null, nodes: [], edges: [], webhook_enabled: false }
const base: ExecutionRead = { execution_id: 'exec', workflow_id: 'flow', status: 'succeeded', started_at: '', finished_at: '', error: null }

describe('execution workflow evidence', () => {
  it('prefers the immutable execution snapshot over the current workflow', () => {
    const snapshot = { ...current, name: 'Executed', version: 3, nodes: [{ id: 'a', node_type: 'core.noop', name: 'A', config: {} }] }
    const resolved = resolveExecutionWorkflow({ ...base, workflow_snapshot: snapshot, workflow_version: 3 }, current)
    expect(resolved).toMatchObject({ source: 'snapshot', version: 3, workflow: { name: 'Executed' } })
  })

  it('labels current workflow use as a legacy fallback', () => {
    expect(resolveExecutionWorkflow(base, current)).toMatchObject({ source: 'legacy-current', workflow: { version: 9 } })
  })
})
