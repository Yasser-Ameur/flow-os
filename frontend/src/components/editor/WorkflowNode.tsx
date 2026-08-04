import type { Edge, Node, NodeProps } from '@xyflow/react'
import { Handle, Position } from '@xyflow/react'

export interface WorkflowNodeData {
  label: string
  nodeType: string
  config: Record<string, unknown>
  onDelete?: () => void
}

export interface WorkflowEdgeData {
  condition: string | null
  data_key: string | null
}

// React Flow requires node/edge data to satisfy `Record<string, unknown>`;
// intersecting with the index signature keeps the typed fields intact.
export type WorkflowFlowNode = Node<WorkflowNodeData & Record<string, unknown>>
export type WorkflowFlowEdge = Edge<WorkflowEdgeData & Record<string, unknown>>

export function WorkflowNode({ data, selected }: NodeProps<WorkflowFlowNode>) {
  return (
    <div
      className={`w-52 rounded-lg border bg-slate-900 px-3 py-2 text-slate-100 shadow-lg transition-shadow ${
        selected ? 'border-indigo-400 shadow-indigo-500/20' : 'border-slate-700'
      }`}
    >
      <Handle type="target" position={Position.Top} className="!h-2 !w-2 !bg-indigo-400" />
      <div className="flex items-start justify-between gap-2">
        <div className="min-w-0">
          <p className="truncate text-sm font-medium">{data.label}</p>
          <p className="truncate text-xs text-slate-500">{data.nodeType}</p>
        </div>
        {data.onDelete !== undefined && selected && (
          <button
            type="button"
            onClick={data.onDelete}
            className="shrink-0 rounded p-0.5 text-slate-400 hover:bg-slate-800 hover:text-rose-300"
            aria-label={`delete ${data.label}`}
          >
            <svg width="12" height="12" viewBox="0 0 16 16" fill="none" aria-hidden="true">
              <path d="M4 4l8 8M12 4l-8 8" stroke="currentColor" strokeWidth="1.5" strokeLinecap="round" />
            </svg>
          </button>
        )}
      </div>
      <Handle type="source" position={Position.Bottom} className="!h-2 !w-2 !bg-emerald-400" />
    </div>
  )
}
