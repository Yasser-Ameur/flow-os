import { useState } from 'react'

import { Button, ErrorBanner, Modal } from '../ui'
import { validatePayloadObject } from '../../lib/schedules'

export function ResumeExecutionDialog({
  onClose,
  onResume,
}: {
  onClose: () => void
  onResume: (payload: Record<string, unknown>) => Promise<void>
}) {
  const [text, setText] = useState('{}')
  const [error, setError] = useState<string | null>(null)
  const [busy, setBusy] = useState(false)

  async function submit() {
    const validated = validatePayloadObject(text)
    if (!validated.ok) {
      setError(validated.error)
      return
    }
    setBusy(true)
    setError(null)
    try {
      await onResume(validated.value)
    } catch (err) {
      setError(err instanceof Error ? err.message : 'failed to resume execution')
      setBusy(false)
    }
  }

  return (
    <Modal title="Resume execution" onClose={onClose} dismissible={!busy}>
      <div className="flex flex-col gap-3">
        <label className="field-group">
          <span className="field-label">Resume payload (JSON object)</span>
          <textarea
            className="field-control mono"
            rows={8}
            value={text}
            onChange={(event) => setText(event.target.value)}
            spellCheck={false}
          />
        </label>
        {error !== null && <ErrorBanner message={error} />}
        <div className="flex justify-end gap-2">
          <Button variant="ghost" onClick={onClose} disabled={busy}>Cancel</Button>
          <Button onClick={() => void submit()} disabled={busy}>{busy ? 'Resuming…' : 'Resume'}</Button>
        </div>
      </div>
    </Modal>
  )
}
