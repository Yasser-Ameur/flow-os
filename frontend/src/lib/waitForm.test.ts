import { describe, expect, it } from 'vitest'

import { emptyWaitFormField, parseWaitForm, serializeWaitForm } from './waitForm'
import type { WaitForm } from './waitForm'

describe('wait node form JSON round trip', () => {
  it('Serializes then parses back to the same editable form', () => {
    const form: WaitForm = {
      title: 'Approve the request',
      fields: [
        { key: 'approved', label: 'Approve?', type: 'boolean', required: true, options: [] },
        { key: 'note', label: 'Note', type: 'select', required: false, options: ['a', 'b'] },
      ],
    }
    expect(parseWaitForm(serializeWaitForm(form))).toEqual(form)
  })

  it('Drops options for a non-select field on write, and reads them back empty', () => {
    const form: WaitForm = {
      title: '',
      fields: [{ key: 'amount', label: 'Amount', type: 'number', required: false, options: ['stale'] }],
    }
    const written = serializeWaitForm(form)
    expect((written.fields as Record<string, unknown>[])[0]).not.toHaveProperty('options')
    expect(parseWaitForm(written)?.fields[0].options).toEqual([])
  })

  it('Returns null for an absent or null form', () => {
    expect(parseWaitForm(null)).toBeNull()
    expect(parseWaitForm(undefined)).toBeNull()
  })

  it('Falls back sanely on a malformed form rather than throwing', () => {
    expect(parseWaitForm('not an object')).toBeNull()
    expect(parseWaitForm({ fields: 'not an array' })).toEqual({ title: '', fields: [] })
    expect(parseWaitForm({ fields: [{ type: 'not-a-real-type' }] })).toEqual({
      title: '',
      fields: [{ key: 'field_0', label: '', type: 'text', required: false, options: [] }],
    })
  })

  it('Generates a distinct default key per index for a new field', () => {
    expect(emptyWaitFormField(0).key).toBe('field_0')
    expect(emptyWaitFormField(1).key).toBe('field_1')
  })
})
