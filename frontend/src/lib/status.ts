export function statusColor(status: string): string {
  switch (status) {
    case 'succeeded':
      return 'green'
    case 'failed':
      return 'red'
    case 'queued':
    case 'running':
      return 'amber'
    case 'cancelled':
      return 'slate'
    case 'paused':
      return 'indigo'
    default:
      return 'slate'
  }
}

export function statusLabel(status: string): string {
  switch (status) {
    case 'succeeded':
      return 'Succeeded'
    case 'failed':
      return 'Failed'
    case 'queued':
      return 'Queued'
    case 'running':
      return 'Running'
    case 'cancelled':
      return 'Cancelled'
    case 'paused':
      return 'Paused'
    default:
      return status
  }
}

const TERMINAL_STATUSES = new Set(['succeeded', 'failed', 'cancelled'])

/** True once an execution has reached a status it will not leave on its own. */
export function isTerminalStatus(status: string): boolean {
  return TERMINAL_STATUSES.has(status)
}

export function formatTimestamp(value: string | null): string {
  if (value === null) {
    return '—'
  }
  return new Date(value).toLocaleString()
}
