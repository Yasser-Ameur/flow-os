import { describe, expect, it } from 'vitest'

import { exportWorkflowDraft, parseWorkflowDraft } from './workflowDraft'

describe('workflow draft transfer', () => {
  it('round trips graph behavior and editor positions', () => {
    const json = exportWorkflowDraft('Loop', 'draft', [{
      id: 'a', position: { x: 12, y: 34 }, data: { label: 'A', nodeType: 'core.noop', config: {}, joinPolicy: 'all' },
    }], [])
    const parsed = parseWorkflowDraft(json)
    expect(parsed.ok).toBe(true)
    if (parsed.ok) {
      expect(parsed.draft.editor.positions.a).toEqual({ x: 12, y: 34 })
      expect(parsed.draft.nodes[0]?.join_policy).toBe('all')
    }
  })

  it('rejects malformed input instead of partially overwriting', () => {
    const parsed = parseWorkflowDraft('{"name":"broken","nodes":[],"edges":"nope"}')
    expect(parsed).toMatchObject({ ok: false })
    if (!parsed.ok) expect(parsed.issues.length).toBeGreaterThan(1)
  })
})
