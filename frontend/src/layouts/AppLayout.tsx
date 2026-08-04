import { NavLink, Outlet, useNavigate } from 'react-router-dom'

import { Badge } from '../components/ui'
import { useAuth } from '../store/auth'

const NAV_ITEMS = [
  { to: '/workflows', label: 'Workflows', permission: 'workflow.read' },
  { to: '/executions', label: 'Executions', permission: 'execution.read' },
  { to: '/credentials', label: 'Credentials', permission: 'credential.read' },
  { to: '/settings', label: 'Settings', permission: 'system.read' },
] as const

export function AppLayout() {
  const user = useAuth((state) => state.user)
  const logout = useAuth((state) => state.logout)
  const hasPermission = useAuth((state) => state.hasPermission)
  const navigate = useNavigate()

  function onLogout() {
    logout()
    navigate('/login', { replace: true })
  }

  const visibleItems = NAV_ITEMS.filter((item) => hasPermission(item.permission))

  return (
    <div className="flex min-h-screen bg-slate-950 text-slate-100">
      <aside className="flex w-56 flex-col border-r border-slate-800 bg-slate-900/40">
        <div className="px-4 py-5">
          <h1 className="text-xl font-semibold tracking-tight">FlowOS</h1>
          <p className="text-xs text-slate-500">Workflow control plane</p>
        </div>
        <nav className="flex flex-1 flex-col gap-1 px-2">
          {visibleItems.map((item) => (
            <NavLink
              key={item.to}
              to={item.to}
              className={({ isActive }) =>
                `rounded-md px-3 py-2 text-sm transition-colors ${
                  isActive
                    ? 'bg-indigo-500/15 text-indigo-300'
                    : 'text-slate-400 hover:bg-slate-800 hover:text-slate-200'
                }`
              }
            >
              {item.label}
            </NavLink>
          ))}
        </nav>
        <div className="border-t border-slate-800 px-4 py-4">
          <p className="truncate text-sm text-slate-200">{user?.email ?? 'unknown'}</p>
          <div className="mt-1 flex flex-wrap gap-1">
            {user?.roles.map((role) => <Badge key={role}>{role}</Badge>)}
          </div>
          <button
            type="button"
            onClick={onLogout}
            className="mt-3 w-full rounded-md px-3 py-1.5 text-left text-sm text-slate-400 transition-colors hover:bg-slate-800 hover:text-white"
          >
            Sign out
          </button>
        </div>
      </aside>
      <main className="flex-1 overflow-x-hidden">
        <Outlet />
      </main>
    </div>
  )
}
