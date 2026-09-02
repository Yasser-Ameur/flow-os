import { describe, expect, it } from 'vitest'

import { getAvailableActions, triggerKindLabel } from './executionActions'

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
})
