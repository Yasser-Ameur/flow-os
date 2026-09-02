/**
 * Editable representation of `core.wait`'s `config.form`, and the JSON shape
 * it round-trips to. Mirrors the manifest in
 * backend/src/flowforge/infrastructure/nodes/wait.py: a field's `key` must be
 * a unique identifier, and `options` only matters for a `select` field.
 */
export type WaitFormFieldType = 'text' | 'textarea' | 'number' | 'boolean' | 'select'

export const WAIT_FORM_FIELD_TYPES: WaitFormFieldType[] = ['text', 'textarea', 'number', 'boolean', 'select']

export interface WaitFormField {
  key: string
  label: string
  type: WaitFormFieldType
  required: boolean
  options: string[]
}

export interface WaitForm {
  title: string
  fields: WaitFormField[]
}

function isFieldType(value: unknown): value is WaitFormFieldType {
  return typeof value === 'string' && (WAIT_FORM_FIELD_TYPES as string[]).includes(value)
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value)
}

/** A blank field for the "add field" action; `index` only seeds a unique-looking default key. */
export function emptyWaitFormField(index: number): WaitFormField {
  return { key: `field_${index}`, label: '', type: 'text', required: false, options: [] }
}

/**
 * Reads `config.form` (arbitrary JSON — it may be hand-edited, absent, or
 * malformed) into the shape the fields editor renders. Never throws: an
 * unreadable piece just falls back to its default so the editor stays usable.
 */
export function parseWaitForm(value: unknown): WaitForm | null {
  if (value === null || value === undefined) return null
  if (!isRecord(value)) return null
  const title = typeof value.title === 'string' ? value.title : ''
  const rawFields = Array.isArray(value.fields) ? value.fields : []
  const fields = rawFields.map((item, index) => {
    const raw = isRecord(item) ? item : {}
    return {
      key: typeof raw.key === 'string' ? raw.key : `field_${index}`,
      label: typeof raw.label === 'string' ? raw.label : '',
      type: isFieldType(raw.type) ? raw.type : 'text',
      required: raw.required === true,
      options: Array.isArray(raw.options) ? raw.options.filter((o): o is string => typeof o === 'string') : [],
    }
  })
  return { title, fields }
}

/** Writes the editor's shape back to the JSON `config.form` expects, omitting `options` where it is not meaningful. */
export function serializeWaitForm(form: WaitForm): Record<string, unknown> {
  return {
    title: form.title,
    fields: form.fields.map((field) => ({
      key: field.key,
      label: field.label,
      type: field.type,
      required: field.required,
      ...(field.type === 'select' ? { options: field.options } : {}),
    })),
  }
}
