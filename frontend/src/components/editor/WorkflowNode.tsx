import type { Edge, Node, NodeProps } from '@xyflow/react'
import { Handle, Position } from '@xyflow/react'

import { Icon } from '../icons'
import { nodeVisual } from './nodeVisual'
import type { NodeState, NodeTone } from './nodeVisual'
import { portHandle } from './ports'

export type JoinPolicy = 'all' | 'any' | 'quorum'
export type EdgeRuntimeState = 'idle' | 'active' | 'observed' | 'skipped' | 'error'

export interface WorkflowNodeData {
  label: string
  nodeType: string
  config: Record<string, unknown>
  state?: NodeState
  stateLabel?: string
  statusKind?: 'config' | 'runtime'
  tone?: NodeTone
  inputPorts?: string[]
  outputPorts?: string[]
  invalidInputPorts?: string[]
  invalidOutputPorts?: string[]
  inboundCount?: number
  joinPolicy?: JoinPolicy
  joinThreshold?: number | null
  onDelete?: () => void
}

export interface WorkflowEdgeData {
  condition: string | null
  data_key: string | null
  input_key?: string | null
  aggregation?: 'list' | null
  loop?: { max_iterations: number } | null
  presentation?: string
  runtimeState?: EdgeRuntimeState
}

export type WorkflowFlowNode = Node<WorkflowNodeData & Record<string, unknown>>
export type WorkflowFlowEdge = Edge<WorkflowEdgeData & Record<string, unknown>>

export function WorkflowNode({ data, selected }: NodeProps<WorkflowFlowNode>) {
  const configCount = Object.keys(data.config).length
  const visual = nodeVisual(data.nodeType)
  const state = data.state ?? 'neutral'
  const stateLabel = data.stateLabel ?? 'Not observed'
  const statusKind = data.statusKind ?? 'config'
  const tone = data.tone ?? visual.tone
  const inputPorts = data.inputPorts?.length ? data.inputPorts : ['input']
  const outputPorts = data.outputPorts?.length ? data.outputPorts : ['output']
  const invalidInputs = new Set(data.invalidInputPorts ?? [])
  const invalidOutputs = new Set(data.invalidOutputPorts ?? [])
  const inboundCount = data.inboundCount ?? 0
  const joinPolicy = data.joinPolicy ?? 'all'

  return (
    <div
      className={`workflow-node node-tone-${tone} node-status-${statusKind} node-state-${state}${selected ? ' selected' : ''}`}
      data-state={state}
      data-testid={`workflow-node-${data.nodeType}`}
    >
      <div className="workflow-node-top">
        <span className="workflow-node-icon"><Icon name={visual.icon} size={15} /></span>
        <span className="workflow-node-copy"><strong>{data.label}</strong><span>{data.nodeType}</span></span>
        {data.onDelete !== undefined && selected && (
          <button type="button" onClick={data.onDelete} className="icon-button" aria-label={`Delete ${data.label}`}><Icon name="x" size={13} /></button>
        )}
      </div>
      <div className="workflow-node-ports">
        <div className="workflow-port-column workflow-port-inputs" aria-label="Input ports">
          {inputPorts.map((port) => (
            <div className={`workflow-port-row${invalidInputs.has(port) ? ' is-invalid' : ''}`} key={port}>
              <Handle className="workflow-port-handle" id={portHandle('input', port)} type="target" position={Position.Left} aria-label={`Input ${port}`} data-testid={`handle-input-${port}`} />
              <span title={port}>{port}</span>
              {invalidInputs.has(port) && <em>invalid</em>}
            </div>
          ))}
        </div>
        <div className="workflow-port-column workflow-port-outputs" aria-label="Output ports">
          {outputPorts.map((port) => (
            <div className={`workflow-port-row${invalidOutputs.has(port) ? ' is-invalid' : ''}`} key={port}>
              {invalidOutputs.has(port) && <em>invalid</em>}
              <span title={port}>{port}</span>
              <Handle className="workflow-port-handle" id={portHandle('output', port)} type="source" position={Position.Right} aria-label={`Output ${port}`} data-testid={`handle-output-${port}`} />
            </div>
          ))}
        </div>
      </div>
      <div className="workflow-node-meta">
        <span><i className="node-state-dot" /> {stateLabel}</span>
        <span>{inboundCount > 1 ? `${joinPolicy} · ${inboundCount} in` : `${configCount} ${configCount === 1 ? 'parameter' : 'parameters'}`}</span>
      </div>
    </div>
  )
}
