import { describe, expect, it } from 'vitest'

import { CRON_PRESETS, scheduleDisplay, validatePayloadObject } from './schedules'

describe('cron presets', () => {
  it('Every preset carries a five-field cron expression', () => {
    for (const preset of CRON_PRESETS) {
      expect(preset.value.split(' ')).toHaveLength(5)
    }
  })

  it('Includes the weekdays-at-nine preset', () => {
    expect(CRON_PRESETS.some((preset) => preset.value === '0 9 * * 1-5')).toBe(true)
  })
})

describe('payload validation', () => {
  it('Empty text is treated as an empty object', () => {
    const result = validatePayloadObject('  ')
    expect(result).toEqual({ ok: true, value: {} })
  })

  it('A JSON object round-trips as-is', () => {
    const result = validatePayloadObject('{"a": 1}')
    expect(result).toEqual({ ok: true, value: { a: 1 } })
  })

  it('Malformed JSON is rejected', () => {
    const result = validatePayloadObject('{not json')
    expect(result.ok).toBe(false)
  })

  it('A JSON array is rejected', () => {
    const result = validatePayloadObject('[1, 2]')
    expect(result.ok).toBe(false)
  })

  it('A bare JSON number is rejected', () => {
    const result = validatePayloadObject('42')
    expect(result.ok).toBe(false)
  })
})

describe('schedule display mapping', () => {
  it('An enabled schedule with no runs yet shows placeholders', () => {
    const display = scheduleDisplay({ enabled: true, next_run_at: null, last_run_at: null, last_error: null, last_failure_at: null })
    expect(display.statusLabel).toBe('Enabled')
    expect(display.nextRunLocal).toBe('—')
    expect(display.lastRunLocal).toBe('—')
    expect(display.hasError).toBe(false)
    expect(display.errorLabel).toBeNull()
  })

  it('A disabled schedule is labelled Disabled', () => {
    const display = scheduleDisplay({ enabled: false, next_run_at: null, last_run_at: null, last_error: null, last_failure_at: null })
    expect(display.statusLabel).toBe('Disabled')
  })

  it('A UTC next_run_at is converted to a local time string', () => {
    const display = scheduleDisplay({ enabled: true, next_run_at: '2026-01-01T00:00:00Z', last_run_at: null, last_error: null, last_failure_at: null })
    expect(display.nextRunLocal).toBe(new Date('2026-01-01T00:00:00Z').toLocaleString())
  })

  it('A schedule whose last fire failed to enqueue is flagged with the message and local time', () => {
    const display = scheduleDisplay({
      enabled: true,
      next_run_at: null,
      last_run_at: null,
      last_error: 'queue unavailable',
      last_failure_at: '2026-01-01T00:00:00Z',
    })
    expect(display.hasError).toBe(true)
    expect(display.errorLabel).toBe(
      `Last fire failed to enqueue: queue unavailable (${new Date('2026-01-01T00:00:00Z').toLocaleString()})`,
    )
  })
})
