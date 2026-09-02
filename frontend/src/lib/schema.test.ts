import { describe, expect, it } from 'vitest'

import {
  coerceFieldValue,
  displayValue,
  parseConfigSchema,
  validateField,
  type SchemaField,
} from './schema'

/**
 * The schema parser is on the path of every node configuration in the editor,
 * including nodes from plugins that did not exist when this code was written.
 * These tests pin the two things that matter: it never drops a field it does
 * not understand, and it never renders a secret in plain text.
 */

function field(overrides: Partial<SchemaField> = {}): SchemaField {
  return {
    name: 'x',
    kind: 'string',
    description: '',
    required: false,
    secret: false,
    multiline: false,
    ...overrides,
  }
}

function byName(schema: ReturnType<typeof parseConfigSchema>) {
  return Object.fromEntries(schema.fields.map((item) => [item.name, item]))
}

describe('parseConfigSchema — flat plugin form', () => {
  it('reads the SDK convention of {field: {type, description}}', () => {
    const schema = parseConfigSchema({
      query: { type: 'string', description: 'The search query.' },
      page: { type: 'integer' },
    })

    const fields = byName(schema)
    expect(schema.empty).toBe(false)
    expect(fields.query.kind).toBe('string')
    expect(fields.query.description).toBe('The search query.')
    expect(fields.page.kind).toBe('integer')
  })

  it('reports an absent or empty schema as empty', () => {
    expect(parseConfigSchema(undefined).empty).toBe(true)
    expect(parseConfigSchema({}).empty).toBe(true)
  })
})

describe('parseConfigSchema — JSON Schema form', () => {
  it('reads properties and required from a JSON Schema object', () => {
    const schema = parseConfigSchema({
      type: 'object',
      properties: {
        topic: { type: 'string', description: 'Topic name.' },
        partition: { type: 'integer' },
      },
      required: ['topic'],
    })

    const fields = byName(schema)
    expect(fields.topic.required).toBe(true)
    expect(fields.partition.required).toBe(false)
  })

  it('does not mistake JSON Schema keywords for configuration fields', () => {
    const schema = parseConfigSchema({
      type: 'object',
      title: 'Config',
      description: 'A config object.',
      required: ['a'],
      properties: { a: { type: 'string' } },
    })

    expect(schema.fields.map((item) => item.name)).toEqual(['a'])
  })

  it('ignores keywords in the flat form too, so a stray "type" is not a field', () => {
    const schema = parseConfigSchema({ type: 'object', query: { type: 'string' } })

    expect(schema.fields.map((item) => item.name)).toEqual(['query'])
  })
})

describe('parseConfigSchema — types', () => {
  it.each([
    ['string', 'string'],
    ['number', 'number'],
    ['integer', 'integer'],
    ['boolean', 'boolean'],
    ['object', 'json'],
    ['array', 'json'],
  ])('maps %s to the %s control', (declared, expected) => {
    const schema = parseConfigSchema({ f: { type: declared } })
    expect(schema.fields[0].kind).toBe(expected)
  })

  it('picks the first non-null type from a union', () => {
    const schema = parseConfigSchema({ f: { type: ['null', 'string'] } })
    expect(schema.fields[0].kind).toBe('string')
  })

  it('renders an enum as a choice regardless of its declared type', () => {
    const schema = parseConfigSchema({
      channel: { type: 'string', enum: ['email', 'slack'] },
    })

    expect(schema.fields[0].kind).toBe('enum')
    expect(schema.fields[0].options).toEqual(['email', 'slack'])
  })

  it("parses core.wait's timeout_seconds and on_timeout config exactly as the manifest declares them", () => {
    const schema = parseConfigSchema({
      timeout_seconds: { type: ['number', 'null'], default: null },
      on_timeout: { type: 'string', enum: ['fail', 'continue'], default: 'fail' },
    })

    const timeoutSeconds = schema.fields.find((field) => field.name === 'timeout_seconds')
    expect(timeoutSeconds?.kind).toBe('number')
    expect(timeoutSeconds?.defaultValue).toBeNull()

    const onTimeout = schema.fields.find((field) => field.name === 'on_timeout')
    expect(onTimeout?.kind).toBe('enum')
    expect(onTimeout?.options).toEqual(['fail', 'continue'])
    expect(onTimeout?.defaultValue).toBe('fail')
  })

  it('coerces non-string enum values so numeric choices still render', () => {
    const schema = parseConfigSchema({ retries: { type: 'integer', enum: [1, 2, 3] } })
    expect(schema.fields[0].options).toEqual(['1', '2', '3'])
  })

  it('carries defaults through so the form can show them', () => {
    const schema = parseConfigSchema({ page: { type: 'integer', default: 1 } })
    expect(schema.fields[0].defaultValue).toBe(1)
  })
})

describe('parseConfigSchema — unknown and malformed input', () => {
  it('falls back to a JSON control rather than dropping an unknown type', () => {
    const schema = parseConfigSchema({ weird: { type: 'quantum' } })

    expect(schema.fields[0].kind).toBe('json')
    expect(schema.fields).toHaveLength(1)
  })

  it('keeps a field whose spec is not an object at all', () => {
    const schema = parseConfigSchema({ broken: 'not-a-spec' })

    // Dropping it would make the value unreachable from the UI entirely.
    expect(schema.fields.map((item) => item.name)).toEqual(['broken'])
    expect(schema.fields[0].kind).toBe('json')
  })

  it('ignores a malformed enum instead of rendering an empty choice list', () => {
    const schema = parseConfigSchema({ f: { type: 'string', enum: [{ nested: true }] } })

    expect(schema.fields[0].kind).toBe('string')
    expect(schema.fields[0].options).toBeUndefined()
  })

  it('treats an empty enum as no constraint', () => {
    const schema = parseConfigSchema({ f: { type: 'string', enum: [] } })
    expect(schema.fields[0].kind).toBe('string')
  })
})

describe('parseConfigSchema — secrets', () => {
  it.each(['api_key', 'apiKey', 'password', 'auth_token', 'client_secret', 'private_key'])(
    'treats %s as secret from its name alone',
    (name) => {
      const schema = parseConfigSchema({ [name]: { type: 'string' } })
      expect(schema.fields[0].secret).toBe(true)
    },
  )

  it.each([
    ['secret', { type: 'string', secret: true }],
    ['writeOnly', { type: 'string', writeOnly: true }],
    ['format: password', { type: 'string', format: 'password' }],
  ])('honours an explicit %s marker', (_label, spec) => {
    const schema = parseConfigSchema({ innocuous_name: spec })
    expect(schema.fields[0].secret).toBe(true)
  })

  it('does not mark ordinary fields as secret', () => {
    const schema = parseConfigSchema({ query: { type: 'string' }, base_url: { type: 'string' } })
    expect(schema.fields.every((item) => !item.secret)).toBe(true)
  })
})

describe('coerceFieldValue', () => {
  it('parses numbers and integers', () => {
    expect(coerceFieldValue(field({ kind: 'number' }), '1.5')).toBe(1.5)
    expect(coerceFieldValue(field({ kind: 'integer' }), '7.9')).toBe(7)
  })

  it('returns undefined for a blank value so the key is removed', () => {
    expect(coerceFieldValue(field(), '')).toBeUndefined()
    expect(coerceFieldValue(field({ kind: 'number' }), '   ')).toBeUndefined()
  })

  it('rejects a non-numeric string for a number field', () => {
    expect(coerceFieldValue(field({ kind: 'number' }), 'abc')).toBeUndefined()
  })

  it('parses valid JSON into structured data', () => {
    expect(coerceFieldValue(field({ kind: 'json' }), '{"a": 1}')).toEqual({ a: 1 })
    expect(coerceFieldValue(field({ kind: 'json' }), '[1, 2]')).toEqual([1, 2])
  })

  it('keeps in-progress JSON text rather than discarding the user edit', () => {
    // Half-typed JSON must survive the keystroke; the field error explains it.
    expect(coerceFieldValue(field({ kind: 'json' }), '{"a":')).toBe('{"a":')
  })

  it('preserves surrounding whitespace in a string value', () => {
    expect(coerceFieldValue(field(), 'hello ')).toBe('hello ')
  })
})

describe('validateField', () => {
  it('reports a missing required value and accepts a missing optional one', () => {
    expect(validateField(field({ required: true }), undefined)).toBe('required')
    expect(validateField(field(), undefined)).toBeNull()
  })

  it.each([
    ['number', 1.5, null],
    ['number', 'x', 'must be a number'],
    ['integer', 2, null],
    ['integer', 2.5, 'must be an integer'],
    ['boolean', true, null],
    ['boolean', 'yes', 'must be true or false'],
    ['json', { a: 1 }, null],
    ['json', 'not json', 'must be valid JSON'],
    ['string', 'ok', null],
    ['string', 5, 'must be text'],
  ])('validates a %s value', (kind, value, expected) => {
    expect(validateField(field({ kind: kind as SchemaField['kind'] }), value)).toBe(expected)
  })

  it('rejects a value outside an enum', () => {
    const enumField = field({ kind: 'enum', options: ['a', 'b'] })

    expect(validateField(enumField, 'a')).toBeNull()
    expect(validateField(enumField, 'c')).toBe('not an allowed value')
  })
})

describe('displayValue', () => {
  it('renders an absent value as an empty string', () => {
    expect(displayValue(field(), undefined)).toBe('')
    expect(displayValue(field(), null)).toBe('')
  })

  it('pretty-prints JSON so an object is editable', () => {
    expect(displayValue(field({ kind: 'json' }), { a: 1 })).toBe('{\n  "a": 1\n}')
  })

  it('leaves in-progress JSON text untouched', () => {
    expect(displayValue(field({ kind: 'json' }), '{"a":')).toBe('{"a":')
  })

  it('stringifies scalars', () => {
    expect(displayValue(field({ kind: 'number' }), 42)).toBe('42')
    expect(displayValue(field({ kind: 'boolean' }), false)).toBe('false')
  })
})

describe('backwards compatibility with real plugin schemas', () => {
  it('renders the NotiFly send schema without hardcoding anything', () => {
    const schema = parseConfigSchema({
      event: { type: 'string', description: 'The notification event.' },
      variables: { type: 'object', description: 'Template variables.' },
      recipients: { type: 'object', description: 'Per-channel addresses.' },
      api_key: { type: 'string', description: 'NotiFly application API key.' },
      base_url: { type: 'string', description: 'NotiFly base URL.' },
    })

    const fields = byName(schema)
    expect(fields.event.kind).toBe('string')
    expect(fields.variables.kind).toBe('json')
    // The plaintext fallback is masked even though the schema never said so.
    expect(fields.api_key.secret).toBe(true)
    expect(fields.base_url.secret).toBe(false)
  })

  it('renders a schema containing a type it has never seen', () => {
    const schema = parseConfigSchema({
      known: { type: 'string' },
      future: { type: 'tensor', description: 'From a newer plugin.' },
    })

    expect(schema.fields).toHaveLength(2)
    expect(byName(schema).future.description).toBe('From a newer plugin.')
  })
})
