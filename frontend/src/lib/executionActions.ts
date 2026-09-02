import { isTerminalStatus } from './status'

export type ExecutionAction = 'cancel' | 'retry' | 'resume'

/** Which execution actions apply to a given execution status. */
export function getAvailableActions(status: string): ExecutionAction[] {
  switch (status) {
    case 'running':
    case 'queued':
    case 'pending':
      return ['cancel']
    case 'failed':
      return ['retry']
    case 'paused':
      return ['resume']
    default:
      return []
  }
}

const TRIGGER_KIND_LABELS: Record<string, string> = {
  manual: 'Manual',
  webhook: 'Webhook',
  cron: 'Scheduled',
  resume: 'Resumed',
  error: 'Error workflow',
  workflow: 'Sub-workflow',
}

/** Display label for an execution's trigger kind; falls back to the raw value for unknown kinds. */
export function triggerKindLabel(kind: string | null | undefined): string {
  if (kind === null || kind === undefined) return '—'
  return TRIGGER_KIND_LABELS[kind] ?? kind
}

/**
 * True when a cancel was durably recorded and the run has not yet reached a
 * terminal state — the window where the UI should show "Cancel requested"
 * instead of (or alongside) an active Cancel action, per POST
 * /executions/{id}/cancel's 202-for-any-pending-or-running-run contract.
 */
export function isCancelRequested(status: string, cancelRequestedAt: string | null | undefined): boolean {
  return cancelRequestedAt != null && !isTerminalStatus(status)
}
