import { describe, expect, it } from 'vitest'

import { safeSerialize } from './safeSerialize'

describe('safe debug serialization', () => {
  it('handles circular legacy output without throwing', () => {
    const value: Record<string, unknown> = { ok: true }
    value.self = value
    expect(safeSerialize(value)).toContain('"[Circular]"')
  })

  it('bounds oversized strings and total output', () => {
    const output = safeSerialize({ payload: 'x'.repeat(10_000) }, { maxChars: 80, maxStringChars: 100 })
    expect(output.length).toBeLessThan(120)
    expect(output).toContain('output truncated')
  })

  it('renders BigInt and hostile getters safely', () => {
    const value = { count: 10n, get broken(): unknown { throw new Error('nope') } }
    expect(safeSerialize(value)).toContain('"10n"')
    expect(safeSerialize(value)).toContain('[Unreadable value]')
  })
})
