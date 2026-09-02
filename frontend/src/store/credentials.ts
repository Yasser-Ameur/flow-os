import { create } from 'zustand'

import { api } from '../api/client'
import type { CredentialSummary } from '../api/types'

const OAUTH2_AUTHORIZATION_CODE = 'oauth2_authorization_code'

interface CredentialsState {
  credentials: CredentialSummary[]
  /** connected/not-connected per oauth2_authorization_code credential id; absent until fetched. */
  connected: Record<string, boolean | null>
  loading: boolean
  error: string | null
  load: () => Promise<void>
  create: (name: string, credentialType: string, payload: Record<string, string>) => Promise<void>
  remove: (id: string) => Promise<void>
  refreshConnected: (id: string) => Promise<void>
}

export const useCredentials = create<CredentialsState>()((set, get) => ({
  credentials: [],
  connected: {},
  loading: false,
  error: null,

  load: async () => {
    set({ loading: true, error: null })
    try {
      const credentials = await api.listCredentials()
      set({ credentials, loading: false })
      const oauth2 = credentials.filter((credential) => credential.credential_type === OAUTH2_AUTHORIZATION_CODE)
      await Promise.all(oauth2.map((credential) => get().refreshConnected(credential.credential_id)))
    } catch (err) {
      set({ error: err instanceof Error ? err.message : 'failed to load credentials', loading: false })
    }
  },

  refreshConnected: async (id: string) => {
    try {
      const credential = await api.getCredential(id)
      set({ connected: { ...get().connected, [id]: credential.connected ?? null } })
    } catch {
      // Best-effort: the row falls back to no connected pill rather than blocking the list.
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
