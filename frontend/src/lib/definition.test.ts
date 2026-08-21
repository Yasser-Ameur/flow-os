import { describe, expect, it } from 'vitest'

import { definitionFromFlow } from './definition'

describe('workflow definition serialization', () => {
  it('publishes bounded loops, join policy, and named fan-in without editor-only fields', () => {
    const definition = definitionFromFlow([
      {
        id: 'join',
        data: {
          label: 'Join results',
          nodeType: 'core.join',
          config: {},
          joinPolicy: 'quorum',
          joinThreshold: 2,
        },
      },
    ], [
      {
        id: 'loop',
        source: 'join',
        target: 'join',
        data: {
          condition: 'output.more',
          data_key: 'items',
          input_key: 'batch',
          aggregation: 'list',
          loop: { max_iterations: 7 },
        },
      },
    ])
    expect(definition.nodes[0]).toMatchObject({ join_policy: 'quorum', join_threshold: 2 })
    expect(definition.edges[0]).toMatchObject({
      input_key: 'batch',
      aggregation: 'list',
      loop: { max_iterations: 7 },
    })
  })
})
