import type { NodeManifestRead } from '../../api/types'
import { parseConfigSchema, validateField } from '../../lib/schema'
import type { IconName } from '../icons'

export type NodeTone = 'core' | 'network' | 'logic' | 'time' | 'data' | 'transform' | 'danger'
export type NodeState = 'neutral' | 'idle' | 'running' | 'success' | 'error' | 'disabled' | 'waiting'

export interface NodeVisual {
  icon: IconName
  tone: NodeTone
}

export function nodeVisual(nodeType: string, category = ''): NodeVisual {
  const semantic = `${nodeType} ${category}`.toLowerCase()
  if (/(http|webhook|request|rest|api|network)/.test(semantic)) return { icon: 'globe', tone: 'network' }
  if (/(condition|branch|filter|switch|route)/.test(semantic)) return { icon: 'branch', tone: 'logic' }
  if (/(delay|schedule|timer|wait|cron)/.test(semantic)) return { icon: 'clock', tone: 'time' }
  if (/(template|transform|format|map|render)/.test(semantic)) return { icon: 'template', tone: 'transform' }
  if (/(constant|data|store|database|input|output)/.test(semantic)) return { icon: 'database', tone: 'data' }
  if (/(fail|error|reject|abort)/.test(semantic)) return { icon: 'activity', tone: 'danger' }
  if (/(code|script|function|expression)/.test(semantic)) return { icon: 'braces', tone: 'core' }
  return { icon: 'bolt', tone: 'core' }
}

export function nodeConfigState(
  manifest: NodeManifestRead | undefined,
  config: Record<string, unknown>,
): { state: NodeState; label: string } {
  if (manifest === undefined) return { state: 'error', label: 'Config · plugin unavailable' }

  const schema = parseConfigSchema(manifest.config_schema)
  const invalid = schema.fields.some((field) => {
    const value = config[field.name] ?? field.defaultValue
    return value !== undefined && validateField(field, value) !== null
  })
  if (invalid) return { state: 'error', label: 'Config · invalid' }

  const missingField = schema.fields.some((field) =>
    field.required && field.defaultValue === undefined && validateField(field, config[field.name]) === 'required',
  )
  const needsCredential = manifest.required_credentials.some((requirement) => !requirement.optional)
    && (typeof config.credential !== 'string' || config.credential.trim() === '')
  if (missingField || needsCredential) return { state: 'idle', label: 'Config · required' }

  return { state: 'neutral', label: 'Config · ready' }
}
