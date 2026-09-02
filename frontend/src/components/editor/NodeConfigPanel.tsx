import Editor from '@monaco-editor/react'
import { useEffect, useState } from 'react'

import type { CredentialSummary, NodeManifestRead, WorkflowSummary } from '../../api/types'
import { Button, ErrorBanner, Input, Select } from '../ui'
import { NodeConfigForm } from './NodeConfigForm'
import type { JoinPolicy, WorkflowEdgeData } from './WorkflowNode'

interface NodeConfigPanelProps {
  label: string
  nodeType: string
  config: Record<string, unknown>
  /** The node's manifest, when the registry knows this node type. */
  manifest?: NodeManifestRead
  credentials: CredentialSummary[]
  /** Other workflows this one may call; forwarded to core.workflow.call's workflow_id selector. */
  workflows?: WorkflowSummary[]
  readOnly: boolean
  inboundCount: number
  joinPolicy: JoinPolicy
  joinThreshold: number | null
  onRename: (name: string) => void
  onConfigChange: (config: Record<string, unknown>) => void
  onJoinChange: (policy: JoinPolicy, threshold: number | null) => void
}

type Mode = 'form' | 'json'

/**
 * The node inspector: a schema-driven form, with raw JSON as an advanced mode.
 *
 * The form is generated from the node's manifest, so standard nodes never
 * require hand-writing JSON. JSON stays available for values a manifest does
 * not describe, and is the only mode for a node type the registry does not
 * know (a workflow referencing an uninstalled plugin, say).
 */
export function NodeConfigPanel({
  label,
  nodeType,
  config,
  manifest,
  credentials,
  workflows,
  readOnly,
  inboundCount,
  joinPolicy,
  joinThreshold,
  onRename,
  onConfigChange,
  onJoinChange,
}: NodeConfigPanelProps) {
  const [mode, setMode] = useState<Mode>('form')
  const [json, setJson] = useState(() => JSON.stringify(config, null, 2))
  const [error, setError] = useState<string | null>(null)

  useEffect(() => {
    setJson(JSON.stringify(config, null, 2))
  }, [config, nodeType])

  useEffect(() => {
    // A node type with no manifest cannot be rendered as a form; fall back so
    // the config stays editable rather than showing an empty panel.
    if (manifest === undefined) setMode('json')
  }, [manifest, nodeType])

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
      <Input
        label="Name"
        value={label}
        disabled={readOnly}
        onChange={(event) => onRename(event.target.value)}
      />
      <div>
        <span className="mb-1 block text-xs font-medium text-slate-400">Type</span>
        <p className="rounded-md border border-slate-800 bg-slate-950 px-3 py-1.5 font-mono text-xs text-slate-400">
          {nodeType}
        </p>
        {manifest === undefined && (
          <p className="mt-1 text-xs text-amber-400">
            Unknown node type — no plugin provides it in this deployment.
          </p>
        )}
        {manifest !== undefined && manifest.description !== '' && (
          <p className="mt-1 text-xs text-slate-500">{manifest.description}</p>
        )}
      </div>

      {(inboundCount > 1 || joinPolicy !== 'all') && (
        <div className="routing-config-block">
          <div className="routing-config-heading">
            <div><span className="eyebrow">Fan-in</span><strong>{inboundCount} inbound routes</strong></div>
            <span className="routing-count">JOIN</span>
          </div>
          <Select
            label="Start node when"
            value={joinPolicy}
            disabled={readOnly}
            onChange={(event) => {
              const policy = event.target.value as JoinPolicy
              onJoinChange(policy, policy === 'quorum' ? (joinThreshold ?? Math.min(2, inboundCount)) : null)
            }}
          >
            <option value="all">All routes arrive</option>
            <option value="any">Any route arrives</option>
            <option value="quorum">A quorum arrives</option>
          </Select>
          {joinPolicy === 'quorum' && (
            <Input
              label="Required routes"
              type="number"
              min={1}
              max={inboundCount}
              value={joinThreshold ?? ''}
              disabled={readOnly}
              hint={`Whole number from 1 to ${inboundCount}.`}
              onChange={(event) => onJoinChange('quorum', event.target.value === '' ? null : Number(event.target.value))}
            />
          )}
          <p className="routing-help">Join policy is execution behavior, not visual ordering.</p>
        </div>
      )}

      <div className="flex items-center gap-2">
        <Button
          variant={mode === 'form' ? 'primary' : 'ghost'}
          disabled={manifest === undefined}
          onClick={() => setMode('form')}
        >
          Form
        </Button>
        <Button variant={mode === 'json' ? 'primary' : 'ghost'} onClick={() => setMode('json')}>
          JSON
        </Button>
      </div>

      {mode === 'form' && manifest !== undefined ? (
        <NodeConfigForm
          manifest={manifest}
          config={config}
          credentials={credentials}
          workflows={workflows}
          readOnly={readOnly}
          onChange={onConfigChange}
        />
      ) : (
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
          {error !== null && <ErrorBanner message={error} />}
        </div>
      )}
    </div>
  )
}

interface EdgeConfigPanelProps {
  condition: string | null
  dataKey: string | null
  targetPort: string | null
  aggregation: 'list' | null
  sourceOutputs: string[]
  targetInputs: string[]
  loop: { max_iterations: number } | null
  closesCycle: boolean
  readOnly: boolean
  onChange: (patch: Partial<WorkflowEdgeData>) => void
  onDelete: () => void
}

export function EdgeConfigPanel({
  condition,
  dataKey,
  targetPort,
  aggregation,
  sourceOutputs,
  targetInputs,
  loop,
  closesCycle,
  readOnly,
  onChange,
  onDelete,
}: EdgeConfigPanelProps) {
  const invalidSourceOutput = dataKey !== null
    && !sourceOutputs.includes('*')
    && !sourceOutputs.includes(dataKey)
  const invalidTargetInput = targetPort !== null
    && !targetInputs.includes('*')
    && !targetInputs.includes(targetPort)
  return (
    <div className="flex flex-col gap-4">
      <div className="edge-route-grid">
        <Select
          label="Source output"
          value={dataKey ?? ''}
          disabled={readOnly}
          onChange={(event) => onChange({ data_key: event.target.value || null })}
        >
          <option value="">Entire output</option>
          {invalidSourceOutput && <option value={dataKey ?? ''}>Invalid · {dataKey}</option>}
          {sourceOutputs.filter((port) => port !== '*' && port !== 'output').map((port) => <option key={port} value={port}>{port}</option>)}
        </Select>
        <Select
          label="Target input"
          value={targetPort ?? ''}
          disabled={readOnly}
          onChange={(event) => onChange({ input_key: event.target.value || null })}
        >
          <option value="">Source node key (legacy)</option>
          {invalidTargetInput && <option value={targetPort ?? ''}>Invalid · {targetPort}</option>}
          {targetInputs.map((port) => <option key={port} value={port}>{port}</option>)}
        </Select>
      </div>
      <Select
        label="When routes share this input"
        value={aggregation ?? ''}
        disabled={readOnly}
        onChange={(event) => onChange({ aggregation: event.target.value === 'list' ? 'list' : null })}
      >
        <option value="">Require one delivery</option>
        <option value="list">Collect deliveries as a list</option>
      </Select>
      <p className="provisional-note"><strong>Named target routing is explicit.</strong> If several routes feed the same input, every delivery must use list collection.</p>
      <Input
        label={loop !== null ? 'Continue loop while' : 'Condition'}
        value={condition ?? ''}
        disabled={readOnly}
        placeholder={loop !== null ? 'e.g. output.has_more == true' : 'e.g. output.success == true'}
        hint="Expressions resolve against output.* and workflow.*."
        onChange={(event) => onChange({ condition: event.target.value || null })}
      />
      <div className={`loop-contract${loop !== null ? ' active' : ''}`}>
        <div className="loop-contract-heading">
          <div><span className="eyebrow">Control flow</span><strong>{loop !== null ? 'Bounded loop' : 'Forward route'}</strong></div>
          <Button
            variant={loop !== null ? 'secondary' : 'ghost'}
            disabled={readOnly}
            onClick={() => onChange({ loop: loop === null ? { max_iterations: 3 } : null })}
          >
            {loop !== null ? 'Remove loop' : 'Mark as loop'}
          </Button>
        </div>
        {loop !== null && (
          <>
            <Input
              label="Maximum total iterations"
              type="number"
              min={1}
              max={1000}
              step={1}
              value={loop.max_iterations}
              disabled={readOnly}
              onChange={(event) => onChange({ loop: { max_iterations: Number(event.target.value) } })}
            />
            <p className="loop-limit-copy"><strong>{loop.max_iterations || '—'} total passes maximum.</strong> The initial pass counts as iteration 1. The condition controls continuation; the bound is always enforced.</p>
            {!closesCycle && <p className="routing-warning">This edge does not currently close a forward path. Check its direction or connect the loop body first.</p>}
          </>
        )}
      </div>
      {!readOnly && <Button variant="danger" onClick={onDelete}>Delete connection</Button>}
    </div>
  )
}

export function InspectorEmpty() {
  return (
    <div className="inspector-empty">
      <span className="inspector-empty-icon" aria-hidden="true">↖</span>
      <p>Select a node to edit its configuration, or an edge to set its condition.</p>
    </div>
  )
}
