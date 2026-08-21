import { describe, expect, it } from 'vitest'

import { layoutWorkflow } from './layout'

const nodes = ['a', 'b', 'c'].map((id) => ({ id, node_type: 'test', name: id, config: {} }))

describe('workflow layout', () => {
  it('lays a bounded cycle along its forward path instead of collapsing it', () => {
    const positions = layoutWorkflow(nodes, [
      { id: 'ab', source: 'a', target: 'b', condition: null, data_key: null },
      { id: 'bc', source: 'b', target: 'c', condition: null, data_key: null },
      { id: 'ca', source: 'c', target: 'a', condition: 'again', data_key: null, loop: { max_iterations: 5 } },
    ])
    expect(positions.a?.y).toBeLessThan(positions.b?.y ?? 0)
    expect(positions.b?.y).toBeLessThan(positions.c?.y ?? 0)
  })
})
