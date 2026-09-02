import type { ErrorRead, ExecutionEvent, NodeModel } from '../api/types'

export const MAX_RUNTIME_EVENTS = 500

export function normalizeDroppedCount(value: number): number {
  return Number.isFinite(value) ? Math.max(0, Math.trunc(value)) : 0
}

export function normalizeRuntimeEvents(events: readonly ExecutionEvent[]): ExecutionEvent[] {
  const sequenced = events
    .map((event, arrival) => ({ event, arrival }))
    .filter(({ event }) => event.schedule_sequence != null && Number.isFinite(event.schedule_sequence))
    .sort((left, right) => (
      (left.event.schedule_sequence as number) - (right.event.schedule_sequence as number)
      || left.arrival - right.arrival
    ))
  let cursor = 0
  return events.map((event) => {
    if (event.schedule_sequence == null || !Number.isFinite(event.schedule_sequence)) return event
    const ordered = sequenced[cursor]?.event ?? event
    cursor += 1
    return ordered
  })
}

export function appendRuntimeEvent(
  events: readonly ExecutionEvent[],
  event: ExecutionEvent,
  limit = MAX_RUNTIME_EVENTS,
): ExecutionEvent[] {
  if (limit < 1) return []
  return normalizeRuntimeEvents([...events, event]).slice(-limit)
}

export type RuntimeNodeState = 'neutral' | 'running' | 'success' | 'error' | 'disabled' | 'waiting'

export interface RuntimeNodeSummary {
  nodeId: string
  nodeName: string
  state: RuntimeNodeState
  label: string
  events: ExecutionEvent[]
  latestOutput: unknown
  latestError: ErrorRead | null
  retryFailures: number
}

const FAILURE_KINDS = new Set(['node.failed', 'node.timed_out', 'node.unknown'])

function failureLabel(kind: string): string {
  if (kind === 'node.timed_out') return 'Timed out'
  if (kind === 'node.unknown') return 'Outcome unknown'
  return 'Failed'
}

export function buildRuntimeNodeSummaries(
  nodes: readonly NodeModel[],
  events: readonly ExecutionEvent[],
  snapshotError: ErrorRead | null = null,
): RuntimeNodeSummary[] {
  const ordered = normalizeRuntimeEvents(events)

  return nodes.map((node) => {
    const nodeEvents = ordered.filter((event) => event.node_id === node.id)
    let state: RuntimeNodeState = 'neutral'
    let label = 'Not observed'
    let latestOutput: unknown = undefined
    let latestError: ErrorRead | null = null
    let retryFailures = 0

    for (const event of nodeEvents) {
      if (event.output !== null && event.output !== undefined) latestOutput = event.output
      if (FAILURE_KINDS.has(event.kind)) {
        retryFailures += 1
        state = 'error'
        label = failureLabel(event.kind)
        latestError = event.error
        continue
      }
      if (event.kind === 'node.started') {
        state = 'running'
        label = event.attempt === null ? 'Running' : `Running · attempt ${event.attempt}`
        latestError = null
      } else if (event.kind === 'node.succeeded') {
        state = 'success'
        label = retryFailures === 0
          ? 'Succeeded'
          : `Succeeded · ${retryFailures} prior ${retryFailures === 1 ? 'failure' : 'failures'}`
        latestError = null
      } else if (event.kind === 'node.waiting') {
        state = 'waiting'
        label = 'Waiting'
        latestError = null
      } else if (event.kind === 'node.skipped') {
        state = 'disabled'
        label = 'Skipped'
      } else if (event.kind === 'node.cancelled') {
        state = 'disabled'
        label = 'Cancelled'
      }
    }

    if (snapshotError?.node_id === node.id) {
      state = 'error'
      label = 'Failed'
      latestError = snapshotError
    }

    return { nodeId: node.id, nodeName: node.name, state, label, events: nodeEvents, latestOutput, latestError, retryFailures }
  })
}

export function primaryRuntimeNode(summaries: readonly RuntimeNodeSummary[]): RuntimeNodeSummary | undefined {
  return summaries.find((summary) => summary.state === 'error')
    ?? summaries.find((summary) => summary.state === 'waiting')
    ?? summaries.find((summary) => summary.state === 'running')
    ?? [...summaries].reverse().find((summary) => summary.state !== 'neutral')
}
