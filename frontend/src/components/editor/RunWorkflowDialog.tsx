import Editor from '@monaco-editor/react'
import { useState } from 'react'

import { ApiError } from '../../api/client'
import { Button, ErrorBanner, Modal, Spinner } from '../ui'

interface RunWorkflowDialogProps {
  workflowName: string
  onClose: () => void
  onRun: (payload: Record<string, unknown>) => Promise<void>
}

export function RunWorkflowDialog({ workflowName, onClose, onRun }: RunWorkflowDialogProps) {
  const [json, setJson] = useState('{\n  \n}')
  const [error, setError] = useState<string | null>(null)
  const [running, setRunning] = useState(false)

  async function handleRun() {
    let payload: Record<string, unknown>
    try {
      const parsed: unknown = JSON.parse(json.trim() === '' ? '{}' : json)
      if (parsed === null || typeof parsed !== 'object' || Array.isArray(parsed)) {
        setError('payload must be a JSON object')
        return
      }
      payload = parsed as Record<string, unknown>
    } catch {
      setError('invalid JSON')
      return
    }
    setError(null)
    setRunning(true)
    try {
      await onRun(payload)
    } catch (err) {
      setError(err instanceof ApiError ? err.message : 'failed to trigger run')
      setRunning(false)
    }
  }

  return (
    <Modal title="Run workflow" onClose={onClose}>
      <p className="mb-3 text-xs text-slate-400">
        Payload for <span className="font-medium text-slate-200">{workflowName}</span>. Exposed to
        nodes and expressions as{' '}
        <code className="font-mono text-indigo-300">workflow</code>.
      </p>
      <Editor
        height="200px"
        language="json"
        theme="vs-dark"
        value={json}
        onChange={(value) => setJson(value ?? '')}
        options={{
          minimap: { enabled: false },
          fontSize: 13,
          tabSize: 2,
          wordWrap: 'on',
          scrollBeyondLastLine: false,
        }}
      />
      {error !== null && (
        <div className="mt-3">
          <ErrorBanner message={error} />
        </div>
      )}
      <div className="mt-4 flex justify-end gap-2">
        <Button variant="ghost" onClick={onClose} disabled={running}>
          Cancel
        </Button>
        <Button onClick={() => void handleRun()} disabled={running}>
          {running ? <Spinner /> : 'Run'}
        </Button>
      </div>
    </Modal>
  )
}
