import { describe, expect, it } from 'vitest'

import { buildResumeCurl, maskResumeToken, resumeDeadlineLocal } from './resumeAccess'

describe('maskResumeToken', () => {
  it('keeps only the last four characters visible', () => {
    expect(maskResumeToken('abcdefghijklmnop')).toBe('•••• mnop')
  })

  it('masks a short token entirely', () => {
    expect(maskResumeToken('ab')).toBe('••')
  })
})

describe('resumeDeadlineLocal', () => {
  it('formats a UTC deadline in local time', () => {
    expect(resumeDeadlineLocal('2026-01-01T00:00:00Z')).toBe(new Date('2026-01-01T00:00:00Z').toLocaleString())
  })

  it('shows a placeholder when there is no deadline', () => {
    expect(resumeDeadlineLocal(null)).toBe('No deadline')
    expect(resumeDeadlineLocal(undefined)).toBe('No deadline')
  })
})

describe('buildResumeCurl', () => {
  it('builds a ready-to-paste curl line with the resume header and an empty payload', () => {
    expect(buildResumeCurl('https://api.example.com/executions/abc/resume', 'tok_123')).toBe(
      'curl -X POST https://api.example.com/executions/abc/resume -H "X-FlowOS-Resume-Token: tok_123" -H "Content-Type: application/json" -d \'{"payload": {}}\'',
    )
  })
})
