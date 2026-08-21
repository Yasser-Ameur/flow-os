import { describe, expect, it } from 'vitest'

import { analyzeGraph } from './graphTopology'

describe('graph topology', () => {
  it('accepts multiple inbound edges and identifies fan-in', () => {
    const result = analyzeGraph(['a', 'b', 'join'], [
      { id: 'a-join', source: 'a', target: 'join' },
      { id: 'b-join', source: 'b', target: 'join' },
    ])
    expect(result.inboundCount.get('join')).toBe(2)
    expect(result.fanInNodeIds.has('join')).toBe(true)
    expect(result.issues).toEqual([])
  })

  it('requires list aggregation when routes share a named input', () => {
    const result = analyzeGraph(['a', 'b', 'join'], [
      { id: 'a-join', source: 'a', target: 'join', input_key: 'items' },
      { id: 'b-join', source: 'b', target: 'join', input_key: 'items', aggregation: 'list' },
    ])
    expect(result.issues.map((issue) => issue.code)).toContain('duplicate_input')
    const valid = analyzeGraph(['a', 'b', 'join'], [
      { id: 'a-join', source: 'a', target: 'join', input_key: 'items', aggregation: 'list' },
      { id: 'b-join', source: 'b', target: 'join', input_key: 'items', aggregation: 'list' },
    ])
    expect(valid.issues).toEqual([])
  })

  it('requires a cycle feedback edge to be explicitly bounded', () => {
    const result = analyzeGraph(['a', 'b', 'c'], [
      { id: 'ab', source: 'a', target: 'b' },
      { id: 'bc', source: 'b', target: 'c' },
      { id: 'ca', source: 'c', target: 'a' },
    ])
    expect(result.feedbackEdgeIds).toEqual(new Set(['ca']))
    expect(result.issues.map((issue) => issue.code)).toContain('unbounded_cycle')
  })

  it('accepts an explicit positive loop budget and leaves a DAG when removed', () => {
    const result = analyzeGraph(['a', 'b', 'c'], [
      { id: 'ab', source: 'a', target: 'b' },
      { id: 'bc', source: 'b', target: 'c' },
      { id: 'ca', source: 'c', target: 'a', loop: { max_iterations: 8 } },
    ])
    expect(result.loopEdgeIds).toEqual(new Set(['ca']))
    expect(result.feedbackEdgeIds.size).toBe(0)
    expect(result.issues).toEqual([])
  })

  it('rejects overlapping loop regions', () => {
    const result = analyzeGraph(['a', 'b', 'c', 'd'], [
      { id: 'ab', source: 'a', target: 'b' },
      { id: 'bc', source: 'b', target: 'c' },
      { id: 'cd', source: 'c', target: 'd' },
      { id: 'ca', source: 'c', target: 'a', loop: { max_iterations: 3 } },
      { id: 'db', source: 'd', target: 'b', loop: { max_iterations: 4 } },
    ])
    expect(result.issues.map((issue) => issue.code)).toContain('overlapping_loops')
  })
})
