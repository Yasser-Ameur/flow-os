import { create } from 'zustand'

import { api } from '../api/client'
import type { WorkflowSummary } from '../api/types'

interface WorkflowsState {
  workflows: WorkflowSummary[]
  loading: boolean
  error: string | null
  load: () => Promise<void>
  create: (name: string, description?: string) => Promise<WorkflowSummary>
  remove: (id: string) => Promise<void>
}

export const useWorkflows = create<WorkflowsState>()((set, get) => ({
  workflows: [],
  loading: false,
  error: null,

  load: async () => {
    set({ loading: true, error: null })
    try {
      const workflows = await api.listWorkflows()
      set({ workflows, loading: false })
    } catch (err) {
      set({ error: err instanceof Error ? err.message : 'failed to load workflows', loading: false })
    }
  },

  create: async (name: string, description?: string) => {
    const workflow = await api.createWorkflow({
      name,
      description: description ?? null,
      nodes: [{ id: 'start', node_type: 'core.noop', name: 'Start', config: {} }],
      edges: [],
    })
    set({ workflows: [...get().workflows, { id: workflow.id, name: workflow.name, version: workflow.version }] })
    return { id: workflow.id, name: workflow.name, version: workflow.version }
  },

  remove: async (id: string) => {
    await api.deleteWorkflow(id)
    set({ workflows: get().workflows.filter((workflow) => workflow.id !== id) })
  },
}))
