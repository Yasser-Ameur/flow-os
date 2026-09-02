import { Fragment, useCallback, useEffect, useState } from 'react'

import { api, ApiError } from '../../api/client'
import type { Schedule, WorkflowSummary } from '../../api/types'
import { Button, ErrorBanner, Input, Modal, Select, Spinner } from '../ui'
import { CRON_PRESETS, scheduleDisplay, validatePayloadObject } from '../../lib/schedules'

function maskedSecret(secret: string | null | undefined): string {
  if (secret === undefined) return 'Unknown — not shown until changed'
  if (secret === null) return 'Not set'
  return `•••• ${secret.slice(-4)}`
}

function SchedulesSection({ workflowId, readOnly }: { workflowId: string; readOnly: boolean }) {
  const [schedules, setSchedules] = useState<Schedule[]>([])
  const [loading, setLoading] = useState(true)
  const [error, setError] = useState<string | null>(null)
  const [cron, setCron] = useState(CRON_PRESETS[0]?.value ?? '* * * * *')
  const [timezone, setTimezone] = useState(() => Intl.DateTimeFormat().resolvedOptions().timeZone)
  const [payloadText, setPayloadText] = useState('{}')
  const [formError, setFormError] = useState<string | null>(null)
  const [creating, setCreating] = useState(false)

  const load = useCallback(async () => {
    setLoading(true)
    setError(null)
    try {
      setSchedules(await api.listSchedules(workflowId))
    } catch (err) {
      setError(err instanceof ApiError ? err.message : 'failed to load schedules')
    } finally {
      setLoading(false)
    }
  }, [workflowId])

  useEffect(() => {
    void load()
  }, [load])

  async function onCreate() {
    const validated = validatePayloadObject(payloadText)
    if (!validated.ok) {
      setFormError(validated.error)
      return
    }
    setFormError(null)
    setCreating(true)
    try {
      await api.createSchedule(workflowId, { cron, timezone, enabled: true, payload: validated.value })
      setPayloadText('{}')
      await load()
    } catch (err) {
      setFormError(err instanceof ApiError ? err.message : 'failed to create schedule')
    } finally {
      setCreating(false)
    }
  }

  async function onToggle(schedule: Schedule) {
    try {
      await api.updateSchedule(schedule.id, { enabled: !schedule.enabled })
      await load()
    } catch (err) {
      setError(err instanceof ApiError ? err.message : 'failed to update schedule')
    }
  }

  async function onDelete(scheduleId: string) {
    try {
      await api.deleteSchedule(scheduleId)
      await load()
    } catch (err) {
      setError(err instanceof ApiError ? err.message : 'failed to delete schedule')
    }
  }

  return (
    <div className="flex flex-col gap-3">
      <p className="eyebrow">Schedules</p>
      {error !== null && <ErrorBanner message={error} />}
      {loading ? (
        <Spinner label="Loading schedules" />
      ) : schedules.length === 0 ? (
        <p className="field-hint">No schedules yet.</p>
      ) : (
        <table className="responsive-table w-full text-left text-sm">
          <thead>
            <tr className="border-b border-slate-800 text-xs uppercase tracking-wide text-slate-400">
              <th className="py-2 pr-4 font-medium">Cron</th>
              <th className="py-2 pr-4 font-medium">Timezone</th>
              <th className="py-2 pr-4 font-medium">Enabled</th>
              <th className="py-2 pr-4 font-medium">Next run</th>
              <th className="py-2 font-medium" />
            </tr>
          </thead>
          <tbody>
            {schedules.map((schedule) => {
              const display = scheduleDisplay(schedule)
              return (
                <Fragment key={schedule.id}>
                  <tr className="border-b border-slate-800/60 last:border-0">
                    <td className="py-2 pr-4 font-mono text-xs text-slate-200" data-label="Cron">{schedule.cron}</td>
                    <td className="py-2 pr-4 text-slate-400" data-label="Timezone">{schedule.timezone}</td>
                    <td className="py-2 pr-4" data-label="Enabled">
                      <label className="flex items-center gap-2 text-xs text-slate-300">
                        <input type="checkbox" checked={schedule.enabled} disabled={readOnly} onChange={() => void onToggle(schedule)} />
                        {display.statusLabel}
                      </label>
                    </td>
                    <td className="py-2 pr-4 text-slate-400" data-label="Next run">{display.nextRunLocal}</td>
                    <td className="py-2" data-label="">
                      <Button variant="ghost" disabled={readOnly} onClick={() => void onDelete(schedule.id)}>Delete</Button>
                    </td>
                  </tr>
                  {display.hasError && (
                    <tr className="border-b border-slate-800/60 last:border-0">
                      <td colSpan={5} className="py-2 pr-4">
                        <p className="field-hint" style={{ color: 'var(--red)' }}>{display.errorLabel}</p>
                      </td>
                    </tr>
                  )}
                </Fragment>
              )
            })}
          </tbody>
        </table>
      )}

      {!readOnly && (
        <div className="flex flex-col gap-2">
          <div className="flex flex-wrap gap-1.5">
            {CRON_PRESETS.map((preset) => (
              <button
                type="button"
                key={preset.value}
                className={`button-base button-ghost${cron === preset.value ? ' selected' : ''}`}
                onClick={() => setCron(preset.value)}
              >
                {preset.label}
              </button>
            ))}
          </div>
          <Input label="Cron expression" value={cron} onChange={(event) => setCron(event.target.value)} />
          <Input label="Timezone" value={timezone} onChange={(event) => setTimezone(event.target.value)} />
          <label className="field-group">
            <span className="field-label">Payload (JSON object)</span>
            <textarea
              className="field-control mono"
              rows={4}
              value={payloadText}
              onChange={(event) => setPayloadText(event.target.value)}
              spellCheck={false}
            />
          </label>
          {formError !== null && <ErrorBanner message={formError} />}
          <div className="flex justify-end">
            <Button onClick={() => void onCreate()} disabled={creating}>{creating ? 'Adding…' : 'Add schedule'}</Button>
          </div>
        </div>
      )}
    </div>
  )
}

export function WorkflowSettingsDrawer({
  workflowId,
  webhookSecret,
  onWebhookSecretChange,
  maxDurationSeconds,
  onMaxDurationSecondsChange,
  errorWorkflowId,
  onErrorWorkflowIdChange,
  otherWorkflows,
  saving,
  saveError,
  readOnly,
  onClose,
  onSave,
}: {
  workflowId: string
  webhookSecret: string | null | undefined
  onWebhookSecretChange: (value: string | null) => void
  maxDurationSeconds: number | null
  onMaxDurationSecondsChange: (value: number | null) => void
  errorWorkflowId: string | null
  onErrorWorkflowIdChange: (value: string | null) => void
  otherWorkflows: WorkflowSummary[]
  saving: boolean
  saveError: string | null
  readOnly: boolean
  onClose: () => void
  onSave: () => Promise<void>
}) {
  const [copied, setCopied] = useState(false)
  const webhookUrl = `${window.location.origin}/webhooks/${workflowId}`

  async function copyWebhookUrl() {
    try {
      await navigator.clipboard.writeText(webhookUrl)
      setCopied(true)
      window.setTimeout(() => setCopied(false), 1500)
    } catch {
      // clipboard access can fail silently (permissions, insecure context); nothing to recover
    }
  }

  return (
    <Modal title="Workflow settings" onClose={onClose} variant="drawer">
      <div className="flex flex-col gap-5">
        <div className="flex flex-col gap-3">
          <p className="eyebrow">Webhook</p>
          <div className="flex items-center gap-2">
            <span className="mono text-sm">{maskedSecret(webhookSecret)}</span>
            {!readOnly && (
              <>
                <Button variant="secondary" onClick={() => onWebhookSecretChange(crypto.randomUUID())}>Generate</Button>
                <Button variant="ghost" onClick={() => onWebhookSecretChange(null)}>Clear</Button>
              </>
            )}
          </div>
          <div className="flex items-center gap-2">
            <span className="mono text-xs text-slate-400">POST {webhookUrl}</span>
            <Button variant="ghost" onClick={() => void copyWebhookUrl()}>{copied ? 'Copied' : 'Copy'}</Button>
          </div>
          <p className="field-hint">Send the secret in the <span className="mono">X-FlowOS-Webhook-Secret</span> header.</p>
        </div>

        <div className="flex flex-col gap-3">
          <Input
            label="Max duration (seconds)"
            type="number"
            min={1}
            disabled={readOnly}
            value={maxDurationSeconds ?? ''}
            onChange={(event) => {
              const raw = event.target.value
              onMaxDurationSecondsChange(raw === '' ? null : Number(raw))
            }}
            hint="Empty means unlimited."
          />
        </div>

        <div className="flex flex-col gap-3">
          <p className="eyebrow">Error workflow</p>
          <Select
            label="Runs automatically when this workflow fails"
            disabled={readOnly}
            value={errorWorkflowId ?? ''}
            onChange={(event) => onErrorWorkflowIdChange(event.target.value === '' ? null : event.target.value)}
          >
            <option value="">None</option>
            {otherWorkflows.map((option) => (
              <option key={option.id} value={option.id}>{option.name}</option>
            ))}
          </Select>
          <p className="field-hint">Receives failed_execution_id, failed_workflow_id, failed_workflow_name, node_id, and error as its payload.</p>
        </div>

        <SchedulesSection workflowId={workflowId} readOnly={readOnly} />

        {saveError !== null && <ErrorBanner message={saveError} />}
        {!readOnly && (
          <div className="flex justify-end gap-2">
            <Button variant="ghost" onClick={onClose} disabled={saving}>Close</Button>
            <Button onClick={() => void onSave()} disabled={saving}>{saving ? <Spinner label="Saving workflow" /> : 'Save'}</Button>
          </div>
        )}
      </div>
    </Modal>
  )
}
