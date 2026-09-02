/**
 * `core.wait`'s four resume modes (mirrors n8n's Wait node), and the config
 * mapping the node inspector and the paused-run panel both read from.
 * Mirrors the manifest and `validate_mode` in
 * backend/src/flowforge/infrastructure/nodes/wait.py: `mode` picks which of
 * `reason`/`timeout_seconds`/`on_timeout`/`form`/`resume_at` apply.
 */
export type WaitMode = 'webhook' | 'form' | 'interval' | 'at'

export const WAIT_MODES: WaitMode[] = ['webhook', 'form', 'interval', 'at']

function isWaitMode(value: unknown): value is WaitMode {
  return typeof value === 'string' && (WAIT_MODES as string[]).includes(value)
}

/** Reads `config.mode`, defaulting to `'webhook'` exactly as the backend does. */
export function readWaitMode(config: Record<string, unknown>): WaitMode {
  return isWaitMode(config.mode) ? config.mode : 'webhook'
}

/** The `config_schema` field names the inspector shows for a given mode, in order. */
export function visibleWaitFields(mode: WaitMode): string[] {
  switch (mode) {
    case 'webhook':
      return ['reason', 'timeout_seconds', 'on_timeout']
    case 'form':
      return ['reason', 'timeout_seconds', 'on_timeout', 'form']
    case 'interval':
      return ['timeout_seconds']
    case 'at':
      return ['resume_at']
  }
}

/** `timeout_seconds`' label changes for mode 'interval' -- it is the whole wait, not a bound on it. */
export function waitTimeoutLabel(mode: WaitMode): string {
  return mode === 'interval' ? 'Resume after (seconds)' : 'timeout_seconds'
}

function pad(value: number): string {
  return String(value).padStart(2, '0')
}

/**
 * Renders an ISO 8601 `resume_at` as the value a `datetime-local` input
 * expects (`YYYY-MM-DDTHH:mm`), in the *viewer's* local time -- exactly what
 * that input always displays, regardless of the offset the string was
 * written with. Returns `''` for anything unparseable, so a hand-edited
 * config never crashes the inspector.
 */
export function resumeAtToLocalInput(resumeAt: unknown): string {
  if (typeof resumeAt !== 'string' || resumeAt === '') return ''
  const date = new Date(resumeAt)
  if (Number.isNaN(date.getTime())) return ''
  return (
    `${date.getFullYear()}-${pad(date.getMonth() + 1)}-${pad(date.getDate())}` +
    `T${pad(date.getHours())}:${pad(date.getMinutes())}`
  )
}

/** `+02:00` / `-05:30` / `+00:00` for the browser's current offset from a given local instant. */
function offsetSuffix(date: Date): string {
  const totalMinutes = -date.getTimezoneOffset()
  const sign = totalMinutes >= 0 ? '+' : '-'
  const abs = Math.abs(totalMinutes)
  return `${sign}${pad(Math.floor(abs / 60))}:${pad(abs % 60)}`
}

/**
 * Converts a `datetime-local` input's value back into the ISO 8601 string
 * with a UTC offset `resume_at` requires -- the browser's own offset, since a
 * `datetime-local` input carries no timezone of its own.
 */
export function localInputToResumeAt(value: string): string | null {
  const match = /^(\d{4}-\d{2}-\d{2})T(\d{2}:\d{2})/.exec(value)
  if (match === null) return null
  const asLocalDate = new Date(value)
  if (Number.isNaN(asLocalDate.getTime())) return null
  return `${match[1]}T${match[2]}:00${offsetSuffix(asLocalDate)}`
}

/**
 * The paused-run panel's message for a self-resuming wait, or `null` when the
 * mode still needs a human (webhook/form) -- those keep the existing resume
 * token card instead.
 */
export function autoResumeMessage(mode: WaitMode, resumeDeadline: string | null | undefined): string | null {
  if (mode !== 'interval' && mode !== 'at') return null
  if (resumeDeadline == null) return null
  const date = new Date(resumeDeadline)
  if (Number.isNaN(date.getTime())) return null
  return `Resumes automatically at ${date.toLocaleString()}`
}
