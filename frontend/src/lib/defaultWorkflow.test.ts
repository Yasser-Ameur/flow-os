import { describe, expect, it } from 'vitest'

import { DEFAULT_WORKFLOW_SEED, DEFAULT_WORKFLOW_TEMPLATE, extractTemplateVariables } from './defaultWorkflow'

describe('extractTemplateVariables', () => {
  it('extracts top-level names from $name and $path.to.value references', () => {
    expect(extractTemplateVariables('$greeting — $workflow.user')).toEqual(['greeting', 'workflow'])
  })

  it('ignores escaped $$ and plain text', () => {
    expect(extractTemplateVariables('cost is $$5, hi $name')).toEqual(['name'])
  })

  it('returns an empty list when there are no variables', () => {
    expect(extractTemplateVariables('no variables here')).toEqual([])
  })
})

describe('default workflow draft', () => {
  it('references no template variable outside the seed node\'s own keys', () => {
    const referenced = new Set(extractTemplateVariables(DEFAULT_WORKFLOW_TEMPLATE))
    const seedKeys = new Set(Object.keys(DEFAULT_WORKFLOW_SEED))
    for (const name of referenced) {
      expect(seedKeys.has(name)).toBe(true)
    }
  })
})
