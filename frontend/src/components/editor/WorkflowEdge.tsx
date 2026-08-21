import {
  BaseEdge,
  EdgeLabelRenderer,
  getBezierPath,
} from '@xyflow/react'
import type { EdgeProps } from '@xyflow/react'

import type { WorkflowFlowEdge } from './WorkflowNode'

export function WorkflowEdge({
  id,
  source,
  target,
  sourceX,
  sourceY,
  targetX,
  targetY,
  sourcePosition,
  targetPosition,
  markerEnd,
  data,
  selected,
}: EdgeProps<WorkflowFlowEdge>) {
  const selfLoop = source === target
  const [bezierPath, labelX, labelY] = getBezierPath({
    sourceX,
    sourceY,
    sourcePosition,
    targetX,
    targetY,
    targetPosition,
    curvature: data?.loop != null ? 0.48 : 0.28,
  })
  const edgePath = selfLoop
    ? `M ${sourceX} ${sourceY} C ${sourceX + 94} ${sourceY - 86}, ${targetX - 94} ${targetY - 86}, ${targetX} ${targetY}`
    : bezierPath
  const classes = [
    'workflow-edge-path',
    data?.loop != null ? 'is-loop' : '',
    data?.runtimeState != null ? `is-${data.runtimeState}` : '',
    selected ? 'is-selected' : '',
  ].filter(Boolean).join(' ')
  const label = data?.presentation

  return (
    <>
      <BaseEdge id={id} path={edgePath} markerEnd={markerEnd} className={classes} />
      {label !== undefined && label !== '' && (
        <EdgeLabelRenderer>
          <div
            className={`workflow-edge-label${data?.loop != null ? ' is-loop' : ''}`}
            style={{ transform: `translate(-50%, -50%) translate(${labelX}px,${selfLoop ? labelY - 42 : labelY}px)` }}
          >
            {data?.loop != null && <span>LOOP · {data.loop.max_iterations}×</span>}
            <strong>{label}</strong>
          </div>
        </EdgeLabelRenderer>
      )}
    </>
  )
}
