import { NavLink, Outlet, useLocation, useNavigate } from 'react-router-dom'

import { Icon } from '../components/icons'
import { useAuth } from '../store/auth'

const NAV_ITEMS = [
  { to: '/workflows', label: 'Workflows', permission: 'workflow.read', icon: 'workflow' },
  { to: '/executions', label: 'Executions', permission: 'execution.read', icon: 'executions' },
  { to: '/credentials', label: 'Credentials', permission: 'credential.read', icon: 'credentials' },
  { to: '/settings', label: 'Settings', permission: 'system.read', icon: 'settings' },
] as const

export function AppLayout() {
  const user = useAuth((state) => state.user)
  const logout = useAuth((state) => state.logout)
  const hasPermission = useAuth((state) => state.hasPermission)
  const navigate = useNavigate()
  const location = useLocation()
  const activeItem = NAV_ITEMS.find((item) => location.pathname.startsWith(item.to))
  const visibleItems = NAV_ITEMS.filter((item) => hasPermission(item.permission))
  const initials = (user?.email ?? 'F').slice(0, 2).toUpperCase()

  function onLogout() {
    logout()
    navigate('/login', { replace: true })
  }

  return (
    <div className="app-shell">
      <aside className="app-sidebar">
        <div className="brand-block">
          <span className="brand-mark"><Icon name="frontier" size={18} /></span>
          <span className="brand-copy"><strong>FlowOS</strong><span>Control plane</span></span>
        </div>

        <div className="workspace-switcher" aria-label="Current workspace">
          <span className="workspace-avatar">SH</span>
          <span className="workspace-name">Self-hosted</span>
        </div>

        <p className="nav-label">Operate</p>
        <nav className="app-nav" aria-label="Primary navigation">
          {visibleItems.map((item) => (
            <NavLink key={item.to} to={item.to} className={({ isActive }) => `app-nav-link${isActive ? ' active' : ''}`}>
              <Icon name={item.icon} size={17} />
              <span>{item.label}</span>
            </NavLink>
          ))}
        </nav>

        <div className="sidebar-foot">
          <p className="sidebar-status"><span className="health-dot" /> Session active</p>
          <button type="button" className="user-menu" onClick={onLogout} title="Sign out">
            <span className="user-avatar">{initials}</span>
            <span className="user-copy"><strong>{user?.email ?? 'Unknown user'}</strong><span>{user?.roles[0] ?? 'member'}</span></span>
            <Icon name="signOut" size={15} />
          </button>
        </div>
      </aside>

      <main className="app-main">
        <header className="topbar">
          <div className="topbar-context"><span>Deployment</span><span>/</span><strong>{activeItem?.label ?? 'Control plane'}</strong></div>
          <div className="topbar-actions">
            <span className="topbar-chip"><Icon name="shield" size={13} /> self-hosted</span>
          </div>
        </header>
        <Outlet />
      </main>
    </div>
  )
}
