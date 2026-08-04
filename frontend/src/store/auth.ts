import { create } from 'zustand'
import { persist } from 'zustand/middleware'

import { api, setTokenProvider, setUnauthorizedHandler } from '../api/client'
import type { Permission, Role, User } from '../api/types'
import { can, permissionsFor } from '../lib/permissions'

interface AuthState {
  token: string | null
  user: User | null
  login: (email: string, password: string) => Promise<void>
  bootstrap: (email: string, password: string) => Promise<void>
  logout: () => void
  permissions: () => Permission[]
  hasPermission: (permission: Permission) => boolean
  hasRole: (role: Role) => boolean
}

export const useAuth = create<AuthState>()(
  persist(
    (set, get) => ({
      token: null,
      user: null,

      login: async (email: string, password: string) => {
        const response = await api.login(email, password)
        set({ token: response.token, user: response.user })
      },

      bootstrap: async (email: string, password: string) => {
        await api.bootstrap(email, password)
      },

      logout: () => set({ token: null, user: null }),

      permissions: () => permissionsFor(get().user?.roles ?? []),

      hasPermission: (permission: Permission) =>
        can(get().user?.roles ?? [], permission),

      hasRole: (role: Role) => (get().user?.roles ?? []).includes(role),
    }),
    {
      name: 'flowos.auth',
      partialize: (state) => ({ token: state.token, user: state.user }),
    },
  ),
)

export function applyAuthMiddleware(): void {
  setTokenProvider(() => useAuth.getState().token)
  setUnauthorizedHandler(() => useAuth.getState().logout())
}
