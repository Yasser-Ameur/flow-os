import { describe, expect, it } from 'vitest'

import type { ErrorRead, ExecutionEvent, NodeModel } from '../api/types'
import { appendRuntimeEvent, buildRuntimeNodeSummaries, normalizeDroppedCount, normalizeRuntimeEvents, primaryRuntimeNode } from './executionRuntime'

const nodes: NodeModel[] = [
  { id: 'fetch', name: 'Fetch orders', node_type: 'core.http_request', config: {} },
  { id: 'send', name: 'Send digest', node_type: 'core.template', config: {} },
]

function event(kind: string, nodeId: string | null, overrides: Partial<ExecutionEvent> = {}): ExecutionEvent {
  return {
    kind,
    node_id: nodeId,
    execution_id: 'exec-1',
    workflow_id: 'flow-1',
    timestamp: '2026-08-19T10:00:00Z',
    attempt: null,
    error: null,
    output: null,
    ...overrides,
  }
}

describe('execution runtime mapping', () => {
  it('normalizes stream gap counts without leaking invalid values', () => {
    expect(normalizeDroppedCount(3.8)).toBe(3)
    expect(normalizeDroppedCount(-4)).toBe(0)
    expect(normalizeDroppedCount(Number.NaN)).toBe(0)
  })

  it('caps plugin debug events while retaining the newest evidence', () => {
    const first = event('plugin.log', 'fetch')
    const second = event('plugin.progress', 'fetch', { timestamp: '2026-08-19T10:00:01Z' })
    const third = event('plugin.status', 'fetch', { timestamp: '2026-08-19T10:00:02Z' })
    expect(appendRuntimeEvent([first, second], third, 2)).toEqual([second, third])
  })

  it('leaves nodes with no scoped events neutral', () => {
    const summaries = buildRuntimeNodeSummaries(nodes, [event('execution.started', null)])
    expect(summaries.map(({ nodeName, state, label }) => ({ nodeName, state, label }))).toEqual([
      { nodeName: 'Fetch orders', state: 'neutral', label: 'Not observed' },
      { nodeName: 'Send digest', state: 'neutral', label: 'Not observed' },
    ])
  })

  it('maps started and succeeded events to their workflow display names', () => {
    const summaries = buildRuntimeNodeSummaries(nodes, [
      event('node.started', 'fetch', { attempt: 1 }),
      event('node.succeeded', 'fetch', { timestamp: '2026-08-19T10:00:01Z', output: { count: 4 } }),
      event('node.started', 'send', { timestamp: '2026-08-19T10:00:02Z', attempt: 2 }),
    ])
    expect(summaries[0]).toMatchObject({ nodeName: 'Fetch orders', state: 'success', label: 'Succeeded', latestOutput: { count: 4 } })
    expect(summaries[1]).toMatchObject({ nodeName: 'Send digest', state: 'running', label: 'Running · attempt 2' })
  })

  it('uses the latest terminal outcome and retains retry history', () => {
    const error: ErrorRead = { kind: 'node_error', message: 'remote refused', node_id: 'fetch', attempt: 1 }
    const [summary] = buildRuntimeNodeSummaries(nodes, [
      event('node.succeeded', 'fetch', { schedule_sequence: 3, timestamp: '2026-08-19T10:00:00Z' }),
      event('node.failed', 'fetch', { error, schedule_sequence: 1, timestamp: '2026-08-19T10:00:02Z' }),
      event('node.started', 'fetch', { attempt: 2, schedule_sequence: 2 }),
    ])
    expect(summary).toMatchObject({ state: 'success', label: 'Succeeded · 1 prior failure', latestError: null, retryFailures: 1 })
  })

  it('sorts engine events, preserves legacy arrival slots, and retains resumed sequence reuse', () => {
    const ordered = normalizeRuntimeEvents([
      event('node.succeeded', 'fetch', { schedule_sequence: 3 }),
      event('plugin.legacy.first', 'fetch', { schedule_sequence: null, timestamp: '2026-08-19T10:00:03Z' }),
      event('node.started', 'fetch', { schedule_sequence: 1 }),
      event('plugin.progress.old', 'fetch', { schedule_sequence: 2 }),
      event('plugin.progress.new', 'fetch', { schedule_sequence: 2 }),
      event('plugin.legacy.second', 'fetch', { schedule_sequence: null, timestamp: '2026-08-19T09:00:00Z' }),
    ])
    expect(ordered.map((item) => [item.schedule_sequence, item.kind])).toEqual([
      [1, 'node.started'],
      [null, 'plugin.legacy.first'],
      [2, 'plugin.progress.old'],
      [2, 'plugin.progress.new'],
      [3, 'node.succeeded'],
      [null, 'plugin.legacy.second'],
    ])
  })

  it('uses a snapshot failure when the stream did not replay its node event', () => {
    const snapshotError: ErrorRead = { kind: 'timeout', message: 'deadline exceeded', node_id: 'send', attempt: 1 }
    const summaries = buildRuntimeNodeSummaries(nodes, [], snapshotError)
    expect(summaries[1]).toMatchObject({ nodeName: 'Send digest', state: 'error', latestError: snapshotError })
    expect(primaryRuntimeNode(summaries)?.nodeName).toBe('Send digest')
  })

  it('represents skipped and cancelled nodes without claiming success', () => {
    const summaries = buildRuntimeNodeSummaries(nodes, [event('node.skipped', 'fetch'), event('node.cancelled', 'send')])
    expect(summaries.map((summary) => [summary.state, summary.label])).toEqual([
      ['disabled', 'Skipped'],
      ['disabled', 'Cancelled'],
    ])
  })

  it('gives a paused node its own waiting state, distinct from running or error', () => {
    const summaries = buildRuntimeNodeSummaries(nodes, [event('node.waiting', 'fetch')])
    expect(summaries[0]).toMatchObject({ state: 'waiting', label: 'Waiting' })
  })
})
