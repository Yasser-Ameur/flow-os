import type { ReactNode } from 'react'
import { Navigate, useLocation } from 'react-router-dom'

import { useAuth } from '../store/auth'

export function RequireAuth({ children }: { children: ReactNode }) {
  const token = useAuth((state) => state.token)
  const location = useLocation()

  if (token === null) {
    return <Navigate to="/login" state={{ from: location }} replace />
  }
  return children
}
