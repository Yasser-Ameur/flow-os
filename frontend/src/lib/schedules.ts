import type { Schedule } from '../api/types'

export interface CronPreset {
  label: string
  value: string
}

export const CRON_PRESETS: readonly CronPreset[] = [
  { label: 'Every minute', value: '* * * * *' },
  { label: 'Hourly', value: '0 * * * *' },
  { label: 'Daily at 09:00', value: '0 9 * * *' },
  { label: 'Weekdays at 09:00', value: '0 9 * * 1-5' },
  { label: 'Monthly on the 1st', value: '0 0 1 * *' },
]

export type PayloadValidation =
  | { ok: true; value: Record<string, unknown> }
  | { ok: false; error: string }

/** Validates schedule payload text as a JSON object (not an array, string, or number). */
export function validatePayloadObject(text: string): PayloadValidation {
  const trimmed = text.trim()
  if (trimmed === '') {
    return { ok: true, value: {} }
  }
  let parsed: unknown
  try {
    parsed = JSON.parse(trimmed)
  } catch {
    return { ok: false, error: 'payload must be valid JSON' }
  }
  if (parsed === null || typeof parsed !== 'object' || Array.isArray(parsed)) {
    return { ok: false, error: 'payload must be a JSON object' }
  }
  return { ok: true, value: parsed as Record<string, unknown> }
}

export interface ScheduleDisplay {
  statusLabel: string
  nextRunLocal: string
  lastRunLocal: string
  hasError: boolean
  errorLabel: string | null
}

/** Maps a schedule read model to display strings, converting UTC timestamps to the viewer's local time. */
export function scheduleDisplay(
  schedule: Pick<Schedule, 'enabled' | 'next_run_at' | 'last_run_at' | 'last_error' | 'last_failure_at'>,
): ScheduleDisplay {
  const hasError = schedule.last_error !== null
  return {
    statusLabel: schedule.enabled ? 'Enabled' : 'Disabled',
    nextRunLocal: schedule.next_run_at === null ? '—' : new Date(schedule.next_run_at).toLocaleString(),
    lastRunLocal: schedule.last_run_at === null ? '—' : new Date(schedule.last_run_at).toLocaleString(),
    hasError,
    errorLabel: hasError
      ? `Last fire failed to enqueue: ${schedule.last_error} (${
          schedule.last_failure_at === null ? 'unknown time' : new Date(schedule.last_failure_at).toLocaleString()
        })`
      : null,
  }
}
