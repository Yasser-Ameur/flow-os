export interface SafeSerializeOptions {
  maxChars?: number
  maxDepth?: number
  maxEntries?: number
  maxStringChars?: number
}

export function safeSerialize(value: unknown, options: SafeSerializeOptions = {}): string {
  const maxChars = options.maxChars ?? 12_000
  const maxDepth = options.maxDepth ?? 6
  const maxEntries = options.maxEntries ?? 50
  const maxStringChars = options.maxStringChars ?? 2_000
  const seen = new WeakSet<object>()

  function bounded(input: unknown, depth: number): unknown {
    if (typeof input === 'string') {
      return input.length > maxStringChars
        ? `${input.slice(0, maxStringChars)}… [${input.length - maxStringChars} chars omitted]`
        : input
    }
    if (typeof input === 'bigint') return `${input.toString()}n`
    if (typeof input === 'number' && !Number.isFinite(input)) return String(input)
    if (input === null || typeof input !== 'object') return input
    if (seen.has(input)) return '[Circular]'
    if (depth >= maxDepth) return '[Max depth reached]'
    seen.add(input)

    if (Array.isArray(input)) {
      const values = input.slice(0, maxEntries).map((item) => bounded(item, depth + 1))
      if (input.length > maxEntries) values.push(`[${input.length - maxEntries} items omitted]`)
      return values
    }

    const result: Record<string, unknown> = {}
    let keys: string[]
    try {
      keys = Object.keys(input)
    } catch {
      return '[Unreadable object]'
    }
    for (const key of keys.slice(0, maxEntries)) {
      try {
        result[key] = bounded((input as Record<string, unknown>)[key], depth + 1)
      } catch {
        result[key] = '[Unreadable value]'
      }
    }
    if (keys.length > maxEntries) result['…'] = `[${keys.length - maxEntries} properties omitted]`
    return result
  }

  let serialized: string
  try {
    serialized = JSON.stringify(bounded(value, 0), null, 2) ?? String(value)
  } catch {
    serialized = '[Output could not be serialized safely]'
  }
  if (serialized.length <= maxChars) return serialized
  return `${serialized.slice(0, Math.max(0, maxChars))}\n… [output truncated]`
}
