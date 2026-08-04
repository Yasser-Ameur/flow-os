import Editor from '@monaco-editor/react'
import { useState } from 'react'
import { useEffect } from 'react'

import { Button, ErrorBanner, Input } from '../ui'

interface NodeConfigPanelProps {
  label: string
  nodeType: string
  config: Record<string, unknown>
  readOnly: boolean
  onRename: (name: string) => void
  onConfigChange: (config: Record<string, unknown>) => void
}

export function NodeConfigPanel({
  label,
  nodeType,
  config,
  readOnly,
  onRename,
  onConfigChange,
}: NodeConfigPanelProps) {
  const [json, setJson] = useState(() => JSON.stringify(config, null, 2))
  const [error, setError] = useState<string | null>(null)

  useEffect(() => {
    setJson(JSON.stringify(config, null, 2))
  }, [config, nodeType])

  function handleChange(value: string | undefined) {
    const next = value ?? ''
    setJson(next)
    if (next.trim() === '') {
      setError('config must be a JSON object')
      return
    }
    try {
      const parsed: unknown = JSON.parse(next)
      if (parsed === null || typeof parsed !== 'object' || Array.isArray(parsed)) {
        setError('config must be a JSON object')
        return
      }
      setError(null)
      onConfigChange(parsed as Record<string, unknown>)
    } catch {
      setError('invalid JSON')
    }
  }

  return (
    <div className="flex flex-col gap-4">
      <Input label="Name" value={label} disabled={readOnly} onChange={(event) => onRename(event.target.value)} />
      <div>
        <span className="mb-1 block text-xs font-medium text-slate-400">Type</span>
        <p className="rounded-md border border-slate-800 bg-slate-950 px-3 py-1.5 font-mono text-xs text-slate-400">
          {nodeType}
        </p>
      </div>
      <div>
        <span className="mb-1 block text-xs font-medium text-slate-400">Config (JSON)</span>
        <Editor
          height="280px"
          language="json"
          theme="vs-dark"
          value={json}
          onChange={handleChange}
          options={{
            minimap: { enabled: false },
            fontSize: 13,
            scrollBeyondLastLine: false,
            tabSize: 2,
            readOnly,
            wordWrap: 'on',
          }}
        />
      </div>
      {error !== null && <ErrorBanner message={error} />}
    </div>
  )
}

interface EdgeConfigPanelProps {
  condition: string | null
  dataKey: string | null
  readOnly: boolean
  onChange: (patch: { condition?: string | null; data_key?: string | null }) => void
}

export function EdgeConfigPanel({ condition, dataKey, readOnly, onChange }: EdgeConfigPanelProps) {
  return (
    <div className="flex flex-col gap-4">
      <Input
        label="Condition"
        value={condition ?? ''}
        disabled={readOnly}
        placeholder="e.g. result.success == true"
        onChange={(event) => onChange({ condition: event.target.value || null })}
      />
      <Input
        label="Data key"
        value={dataKey ?? ''}
        disabled={readOnly}
        placeholder="e.g. output"
        onChange={(event) => onChange({ data_key: event.target.value || null })}
      />
    </div>
  )
}

interface InspectorEmptyProps {
  onDelete: () => void
}

export function InspectorEmpty({ onDelete }: InspectorEmptyProps) {
  return (
    <div className="flex flex-col items-start gap-2 text-sm text-slate-400">
      <p>Select a node to edit its configuration, or an edge to set its condition.</p>
      <Button variant="danger" onClick={onDelete}>
        Delete selected
      </Button>
    </div>
  )
}
