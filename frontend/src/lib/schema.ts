/**
 * Turns a node's `config_schema` into the fields the editor renders.
 *
 * The form is entirely schema-driven: nothing here branches on a node type, so
 * a plugin installed tomorrow gets a real form with no frontend change. Two
 * schema shapes are accepted, because both exist in the wild:
 *
 *  - the flat plugin convention, `{ field: { type, description, ... } }`, which
 *    the SDK's `NodeManifest.config_schema` uses;
 *  - a JSON Schema object, `{ type: 'object', properties: {...}, required: [] }`,
 *    which `NodeContract.config_schema` is documented as.
 *
 * Anything unrecognised degrades to a JSON field rather than being dropped, so
 * a config value is never silently unreachable from the UI.
 */

export type FieldKind = 'string' | 'number' | 'integer' | 'boolean' | 'enum' | 'json'

export interface SchemaField {
  name: string
  kind: FieldKind
  description: string
  required: boolean
  /** Default applied when the field is absent from the config. */
  defaultValue?: unknown
  /** Allowed values, when the schema constrains them. */
  options?: string[]
  /** Render as a masked input and never echo the value in previews. */
  secret: boolean
  /** Render a multi-line control (long text, templates, bodies). */
  multiline: boolean
}

export interface ParsedSchema {
  fields: SchemaField[]
  /** True when the schema described no usable fields. */
  empty: boolean
}

/**
 * Field names that hold secrets even when the schema does not say so.
 *
 * Plugins should mark secret fields explicitly (`secret: true`, or JSON
 * Schema's `writeOnly` / `format: 'password'`). This list is the fallback so a
 * plugin that forgets still does not render an API key in plain text.
 */
const SECRET_NAME_PATTERN = /(^|[._-])(api_?key|secret|password|token|passphrase|private_?key)$/i

const MULTILINE_NAME_PATTERN = /(^|[._-])(body|template|content|message|script|query_body)$/i

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value)
}

function firstType(raw: unknown): string | undefined {
  if (typeof raw === 'string') return raw
  if (Array.isArray(raw)) {
    const named = raw.find((item) => typeof item === 'string' && item !== 'null')
    return typeof named === 'string' ? named : undefined
  }
  return undefined
}

function toOptions(raw: unknown): string[] | undefined {
  if (!Array.isArray(raw) || raw.length === 0) return undefined
  const options = raw.filter(
    (item): item is string | number | boolean =>
      typeof item === 'string' || typeof item === 'number' || typeof item === 'boolean',
  )
  return options.length === raw.length ? options.map(String) : undefined
}

function isSecret(name: string, spec: Record<string, unknown>): boolean {
  if (spec.secret === true || spec.writeOnly === true) return true
  if (spec.format === 'password') return true
  return SECRET_NAME_PATTERN.test(name)
}

function isMultiline(name: string, spec: Record<string, unknown>): boolean {
  if (spec.format === 'textarea' || spec.multiline === true) return true
  return MULTILINE_NAME_PATTERN.test(name)
}

function kindOf(spec: Record<string, unknown>, options: string[] | undefined): FieldKind {
  if (options !== undefined) return 'enum'
  switch (firstType(spec.type)) {
    case 'string':
      return 'string'
    case 'number':
      return 'number'
    case 'integer':
      return 'integer'
    case 'boolean':
      return 'boolean'
    case 'object':
    case 'array':
      return 'json'
    default:
      return 'json'
  }
}

function toField(name: string, raw: unknown, required: Set<string>): SchemaField {
  const spec = isRecord(raw) ? raw : {}
  const options = toOptions(spec.enum)
  return {
    name,
    kind: kindOf(spec, options),
    description: typeof spec.description === 'string' ? spec.description : '',
    required: required.has(name) || spec.required === true,
    defaultValue: spec.default,
    options,
    secret: isSecret(name, spec),
    multiline: isMultiline(name, spec),
  }
}

/** Parse a node's `config_schema` into renderable fields. */
export function parseConfigSchema(schema: Record<string, unknown> | undefined): ParsedSchema {
  if (schema === undefined || Object.keys(schema).length === 0) {
    return { fields: [], empty: true }
  }

  // JSON Schema object form.
  const properties = isRecord(schema.properties) ? schema.properties : undefined
  const source = properties ?? schema
  const required = new Set<string>(
    Array.isArray(schema.required)
      ? schema.required.filter((item): item is string => typeof item === 'string')
      : [],
  )

  const fields = Object.entries(source)
    // When no `properties` key exists we are reading the flat form, where the
    // JSON Schema keywords below would otherwise be mistaken for fields.
    .filter(([name]) => properties !== undefined || !isSchemaKeyword(name))
    .map(([name, raw]) => toField(name, raw, required))

  return { fields, empty: fields.length === 0 }
}

const SCHEMA_KEYWORDS = new Set([
  '$schema',
  '$id',
  'type',
  'title',
  'description',
  'required',
  'additionalProperties',
  'examples',
  'default',
])

function isSchemaKeyword(name: string): boolean {
  return SCHEMA_KEYWORDS.has(name)
}

/** Coerce a form input value into the type the schema declares. */
export function coerceFieldValue(field: SchemaField, raw: string): unknown | undefined {
  const text = raw.trim()
  if (text === '') return undefined
  switch (field.kind) {
    case 'number':
    case 'integer': {
      const parsed = Number(text)
      if (!Number.isFinite(parsed)) return undefined
      return field.kind === 'integer' ? Math.trunc(parsed) : parsed
    }
    case 'json':
      try {
        return JSON.parse(text)
      } catch {
        // Keep the raw text so the user's in-progress edit is not discarded;
        // the field-level error tells them it is not valid JSON yet.
        return text
      }
    default:
      return raw
  }
}

/** Return a validation message for `value`, or `null` when it is acceptable. */
export function validateField(field: SchemaField, value: unknown): string | null {
  const missing = value === undefined || value === null || value === ''
  if (missing) return field.required ? 'required' : null
  switch (field.kind) {
    case 'number':
      return typeof value === 'number' ? null : 'must be a number'
    case 'integer':
      return typeof value === 'number' && Number.isInteger(value) ? null : 'must be an integer'
    case 'boolean':
      return typeof value === 'boolean' ? null : 'must be true or false'
    case 'enum':
      return field.options?.includes(String(value)) === true ? null : 'not an allowed value'
    case 'json':
      return typeof value === 'object' ? null : 'must be valid JSON'
    default:
      return typeof value === 'string' ? null : 'must be text'
  }
}

/** Render a config value for display in a text input. */
export function displayValue(field: SchemaField, value: unknown): string {
  if (value === undefined || value === null) return ''
  if (field.kind === 'json') {
    return typeof value === 'string' ? value : JSON.stringify(value, null, 2)
  }
  return String(value)
}
