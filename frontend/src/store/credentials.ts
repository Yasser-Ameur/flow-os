import { create } from 'zustand'

import { api } from '../api/client'
import type { CredentialSummary } from '../api/types'

interface CredentialsState {
  credentials: CredentialSummary[]
  loading: boolean
  error: string | null
  load: () => Promise<void>
  create: (name: string, credentialType: string, payload: Record<string, string>) => Promise<void>
  remove: (id: string) => Promise<void>
}

export const useCredentials = create<CredentialsState>()((set, get) => ({
  credentials: [],
  loading: false,
  error: null,

  load: async () => {
    set({ loading: true, error: null })
    try {
      const credentials = await api.listCredentials()
      set({ credentials, loading: false })
    } catch (err) {
      set({ error: err instanceof Error ? err.message : 'failed to load credentials', loading: false })
    }
  },

  create: async (name, credentialType, payload) => {
    const credential = await api.createCredential({ name, credential_type: credentialType, payload })
    set({
      credentials: [
        ...get().credentials,
        {
          credential_id: credential.credential_id,
          name: credential.name,
          credential_type: credential.credential_type,
        },
      ],
    })
  },

  remove: async (id: string) => {
    await api.deleteCredential(id)
    set({ credentials: get().credentials.filter((credential) => credential.credential_id !== id) })
  },
}))
