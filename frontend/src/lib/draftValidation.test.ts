import { describe, expect, it } from 'vitest'

import type { NodeManifestRead } from '../api/types'
import { validateWorkflowDraftForImport } from './draftValidation'
import type { WorkflowDraft } from './workflowDraft'

const baseDraft: WorkflowDraft = {
  format: 'flowos.workflow-draft',
  format_version: 1,
  name: 'Imported',
  description: null,
  nodes: [{ id: 'a', node_type: 'plugin.missing', name: 'Missing', config: {} }],
  edges: [],
  editor: { positions: {} },
}

function manifest(): NodeManifestRead {
  return {
    node_type: 'core.http', display_name: 'HTTP', description: '', category: 'network', icon: '', version: '1',
    input_keys: [], output_keys: ['body'], required_credentials: [],
    config_schema: { type: 'object', properties: { url: { type: 'string' } }, required: ['url'] },
  }
}

describe('draft import integrity', () => {
  it('Import not applied when a node type is unknown', () => {
    const issues = validateWorkflowDraftForImport(baseDraft, [manifest()])
    const applied = issues.length === 0
    expect(applied).toBe(false)
    expect(issues[0]).toContain('unknown node type')
  })

  it('Import not applied when schema-required configuration is missing', () => {
    const draft: WorkflowDraft = { ...baseDraft, nodes: [{ id: 'a', node_type: 'core.http', name: 'Fetch', config: {} }] }
    const issues = validateWorkflowDraftForImport(draft, [manifest()])
    expect(issues).toContain('Fetch: configuration required.')
  })
})
