import { describe, expect, it } from 'vitest'

import {
  autoResumeMessage,
  localInputToResumeAt,
  readWaitMode,
  resumeAtToLocalInput,
  visibleWaitFields,
  waitTimeoutLabel,
} from './waitMode'

describe('readWaitMode', () => {
  it('defaults to webhook when mode is absent, exactly as the backend does', () => {
    expect(readWaitMode({})).toBe('webhook')
  })

  it('reads a valid mode as-is', () => {
    expect(readWaitMode({ mode: 'interval' })).toBe('interval')
    expect(readWaitMode({ mode: 'at' })).toBe('at')
    expect(readWaitMode({ mode: 'form' })).toBe('form')
  })

  it('falls back to webhook for a garbage mode value, never crashing the inspector', () => {
    expect(readWaitMode({ mode: 'carrier-pigeon' })).toBe('webhook')
    expect(readWaitMode({ mode: 42 })).toBe('webhook')
  })
})

describe('visibleWaitFields', () => {
  it('shows reason, timeout_seconds, on_timeout for webhook', () => {
    expect(visibleWaitFields('webhook')).toEqual(['reason', 'timeout_seconds', 'on_timeout'])
  })

  it('adds the form fields editor on top of webhook for form', () => {
    expect(visibleWaitFields('form')).toEqual(['reason', 'timeout_seconds', 'on_timeout', 'form'])
  })

  it('shows only timeout_seconds for interval', () => {
    expect(visibleWaitFields('interval')).toEqual(['timeout_seconds'])
  })

  it('shows only resume_at for at', () => {
    expect(visibleWaitFields('at')).toEqual(['resume_at'])
  })
})

describe('waitTimeoutLabel', () => {
  it('relabels timeout_seconds as a resume delay for interval', () => {
    expect(waitTimeoutLabel('interval')).toBe('Resume after (seconds)')
  })

  it('keeps the raw field name for the other modes', () => {
    expect(waitTimeoutLabel('webhook')).toBe('timeout_seconds')
    expect(waitTimeoutLabel('form')).toBe('timeout_seconds')
  })
})

describe('resumeAtToLocalInput / localInputToResumeAt round-trip', () => {
  it('round-trips a datetime-local value through an ISO resume_at and back', () => {
    const local = '2099-06-15T14:30'
    const iso = localInputToResumeAt(local)
    expect(iso).not.toBeNull()
    expect(iso).toMatch(/^2099-06-15T14:30:00[+-]\d{2}:\d{2}$/)
    expect(resumeAtToLocalInput(iso)).toBe(local)
  })

  it('returns an empty string for an unparseable resume_at', () => {
    expect(resumeAtToLocalInput('not a date')).toBe('')
    expect(resumeAtToLocalInput(undefined)).toBe('')
    expect(resumeAtToLocalInput(null)).toBe('')
  })

  it('returns null for a malformed datetime-local value', () => {
    expect(localInputToResumeAt('')).toBeNull()
    expect(localInputToResumeAt('nope')).toBeNull()
  })
})

describe('autoResumeMessage', () => {
  it('is null for webhook and form -- those keep the manual resume card', () => {
    expect(autoResumeMessage('webhook', '2099-01-01T00:00:00Z')).toBeNull()
    expect(autoResumeMessage('form', '2099-01-01T00:00:00Z')).toBeNull()
  })

  it('is null when there is no deadline to report', () => {
    expect(autoResumeMessage('interval', null)).toBeNull()
    expect(autoResumeMessage('interval', undefined)).toBeNull()
  })

  it('reports the local time for interval and at', () => {
    const deadline = '2099-01-01T00:00:00Z'
    expect(autoResumeMessage('interval', deadline)).toBe(
      `Resumes automatically at ${new Date(deadline).toLocaleString()}`,
    )
    expect(autoResumeMessage('at', deadline)).toBe(
      `Resumes automatically at ${new Date(deadline).toLocaleString()}`,
    )
  })
})
