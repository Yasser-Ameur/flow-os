import type { WorkflowEdgeData } from './WorkflowNode'

export function edgePresentation(data: WorkflowEdgeData): string | undefined {
  const condition = data.condition?.trim()
  const dataKey = data.data_key?.trim()
  const targetPort = data.input_key?.trim()
  const route = dataKey || targetPort
    ? `${dataKey || 'all'} → ${targetPort || 'input'}`
    : undefined
  const label = condition !== undefined && condition !== ''
    ? `${route ? `${route} · ` : ''}if ${condition}`
    : route
  return label !== undefined && label.length > 42 ? `${label.slice(0, 39)}…` : label
}
