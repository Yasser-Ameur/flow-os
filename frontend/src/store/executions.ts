import { create } from 'zustand'

import { api } from '../api/client'
import type { ExecutionRead } from '../api/types'

interface ExecutionsState {
  executions: ExecutionRead[]
  loading: boolean
  error: string | null
  load: () => Promise<void>
}

export const useExecutions = create<ExecutionsState>()((set) => ({
  executions: [],
  loading: false,
  error: null,

  load: async () => {
    set({ loading: true, error: null })
    try {
      const executions = await api.listExecutions()
      set({ executions, loading: false })
    } catch (err) {
      set({ error: err instanceof Error ? err.message : 'failed to load executions', loading: false })
    }
  },
}))
