import { describe, expect, it } from 'vitest'

import type { NodeManifestRead } from '../../api/types'
import { analyzePortBindings, outputDataKey, portHandle, portName, semanticPorts } from './ports'

describe('semantic graph ports', () => {
  it('normalizes manifest ports and falls back honestly', () => {
    expect(semanticPorts(undefined, 'input')).toEqual(['input'])
    expect(semanticPorts({ input_keys: [' value ', 'value'], output_keys: [], } as never, 'input')).toEqual(['value'])
  })

  it('round trips names in handle ids', () => {
    const handle = portHandle('output', 'result/status')
    expect(portName(handle)).toBe('result/status')
    expect(outputDataKey(handle)).toBe('result/status')
    expect(outputDataKey(portHandle('output', '*'))).toBeNull()
  })

  it('keeps stale persisted bindings visible as explicit invalid ports', () => {
    const base = {
      description: '', category: 'test', icon: '', version: '1', config_schema: {}, required_credentials: [],
    }
    const manifest: NodeManifestRead = {
      ...base, node_type: 'source', display_name: 'Source', input_keys: [], output_keys: ['ok'],
    }
    const target: NodeManifestRead = {
      ...base, node_type: 'target', display_name: 'Target', input_keys: ['items'], output_keys: [],
    }
    const result = analyzePortBindings(
      [{ id: 'a', node_type: 'source' }, { id: 'b', node_type: 'target' }],
      [{ id: 'edge', source: 'a', target: 'b', data_key: 'removed', input_key: 'legacy' }],
      [manifest, target],
    )
    expect(result.invalidOutputs.get('a')).toEqual(['removed'])
    expect(result.invalidInputs.get('b')).toEqual(['legacy'])
    expect(result.issues.map((issue) => issue.code)).toEqual(['invalid_source_port', 'invalid_target_port'])
  })

  it('accepts arbitrary persisted keys for wildcard manifests', () => {
    const manifest: NodeManifestRead = {
      node_type: 'passthrough', display_name: 'Passthrough', description: '', category: 'test', icon: '', version: '1',
      input_keys: ['*'], output_keys: ['*'], config_schema: {}, required_credentials: [],
    }
    const result = analyzePortBindings(
      [{ id: 'a', node_type: 'passthrough' }],
      [{ id: 'edge', source: 'a', target: 'a', data_key: 'dynamic_out', input_key: 'dynamic_in' }],
      [manifest],
    )
    expect(result.issues).toEqual([])
  })
})
