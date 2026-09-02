import { describe, expect, it } from 'vitest'

import { getAvailableActions, isCancelRequested, triggerKindLabel } from './executionActions'

describe('available actions by execution status', () => {
  it('A running execution can be cancelled', () => {
    expect(getAvailableActions('running')).toEqual(['cancel'])
  })

  it('A queued execution can be cancelled', () => {
    expect(getAvailableActions('queued')).toEqual(['cancel'])
  })

  it('A failed execution can be retried from checkpoint', () => {
    expect(getAvailableActions('failed')).toEqual(['retry'])
  })

  it('A paused execution can be resumed', () => {
    expect(getAvailableActions('paused')).toEqual(['resume'])
  })

  it('A terminal succeeded execution offers no actions', () => {
    expect(getAvailableActions('succeeded')).toEqual([])
  })

  it('A cancelled execution offers no actions', () => {
    expect(getAvailableActions('cancelled')).toEqual([])
  })
})

describe('trigger kind display mapping', () => {
  it('Maps known kinds to readable labels', () => {
    expect(triggerKindLabel('manual')).toBe('Manual')
    expect(triggerKindLabel('webhook')).toBe('Webhook')
    expect(triggerKindLabel('cron')).toBe('Scheduled')
    expect(triggerKindLabel('resume')).toBe('Resumed')
    expect(triggerKindLabel('error')).toBe('Error workflow')
  })

  it('Falls back to the raw value for an unknown kind', () => {
    expect(triggerKindLabel('mystery')).toBe('mystery')
  })

  it('Renders a placeholder when the kind is absent', () => {
    expect(triggerKindLabel(null)).toBe('—')
    expect(triggerKindLabel(undefined)).toBe('—')
  })

  it('Labels a sub-workflow trigger', () => {
    expect(triggerKindLabel('workflow')).toBe('Sub-workflow')
  })
})

describe('cancel-requested derivation', () => {
  it('Is true once a cancel is durably recorded on a running execution', () => {
    expect(isCancelRequested('running', '2024-01-01T00:00:00Z')).toBe(true)
  })

  it('Is true for a still-queued execution with a cancel recorded', () => {
    expect(isCancelRequested('queued', '2024-01-01T00:00:00Z')).toBe(true)
  })

  it('Is false once the execution reaches a terminal state', () => {
    expect(isCancelRequested('cancelled', '2024-01-01T00:00:00Z')).toBe(false)
    expect(isCancelRequested('succeeded', '2024-01-01T00:00:00Z')).toBe(false)
    expect(isCancelRequested('failed', '2024-01-01T00:00:00Z')).toBe(false)
  })

  it('Is false when no cancel was recorded', () => {
    expect(isCancelRequested('running', null)).toBe(false)
    expect(isCancelRequested('running', undefined)).toBe(false)
  })
})
