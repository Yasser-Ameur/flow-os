import { describe, expect, it } from 'vitest'

import type { NodeManifestRead } from '../../api/types'
import { nodeConfigState, nodeVisual } from './nodeVisual'

function manifest(overrides: Partial<NodeManifestRead> = {}): NodeManifestRead {
  return {
    node_type: 'core.http_request',
    display_name: 'HTTP request',
    description: '',
    category: 'network',
    icon: '',
    version: '1.0.0',
    input_keys: [],
    output_keys: [],
    config_schema: {},
    required_credentials: [],
    ...overrides,
  }
}

describe('node visuals', () => {
  it('derives a network visual from manifest semantics', () => {
    expect(nodeVisual('plugin.http_request', 'network')).toEqual({ icon: 'globe', tone: 'network' })
  })

  it('does not claim an unknown plugin is ready', () => {
    expect(nodeConfigState(undefined, {})).toEqual({ state: 'error', label: 'Config · plugin unavailable' })
  })

  it('marks missing required configuration as idle', () => {
    const state = nodeConfigState(manifest({
      config_schema: { type: 'object', properties: { url: { type: 'string' } }, required: ['url'] },
    }), {})
    expect(state).toEqual({ state: 'idle', label: 'Config · required' })
  })

  it('marks malformed configuration as an error', () => {
    const state = nodeConfigState(manifest({ config_schema: { retries: { type: 'integer' } } }), { retries: 'three' })
    expect(state).toEqual({ state: 'error', label: 'Config · invalid' })
  })

  it('requires declared credentials and reports readiness once selected', () => {
    const secured = manifest({ required_credentials: [{ name: 'api', credential_type: 'api_key', purpose: '', optional: false }] })
    expect(nodeConfigState(secured, {}).state).toBe('idle')
    expect(nodeConfigState(secured, { credential: 'service-key' })).toEqual({ state: 'neutral', label: 'Config · ready' })
  })
})
