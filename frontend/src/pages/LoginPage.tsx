import { useState } from 'react'
import type { FormEvent } from 'react'
import { Link, useLocation, useNavigate } from 'react-router-dom'

import { ApiError } from '../api/client'
import { ParticleReveal } from '../components/canvasui/ParticleReveal'
import { Button, ErrorBanner, Input } from '../components/ui'
import { Icon } from '../components/icons'
import { useAuth } from '../store/auth'

export function LoginPage() {
  const login = useAuth((state) => state.login)
  const navigate = useNavigate()
  const location = useLocation()
  const [email, setEmail] = useState('')
  const [password, setPassword] = useState('')
  const [error, setError] = useState<string | null>(null)
  const [busy, setBusy] = useState(false)

  const from = (location.state as { from?: { pathname?: string } } | null)?.from?.pathname ?? '/workflows'

  async function onSubmit(event: FormEvent) {
    event.preventDefault()
    setError(null)
    setBusy(true)
    try {
      await login(email, password)
      navigate(from, { replace: true })
    } catch (err) {
      if (err instanceof ApiError) {
        setError(err.message)
      } else {
        setError('unexpected error signing in')
      }
    } finally {
      setBusy(false)
    }
  }

  return (
    <div className="auth-shell">
      <ParticleReveal className="auth-story-effect" radius={300} softness={0.65} size={3} scatter={28} drift={0.18} aberration={1.5} bend={4} fade={0.34} background="#0C0C0B">
        <section className="auth-story" aria-label="FlowOS introduction">
          <div className="auth-brand"><span className="brand-mark"><Icon name="frontier" size={18} /></span> FlowOS</div>
          <div className="auth-message">
            <p className="eyebrow">Compiled workflow engine</p>
            <h2>The workflow you draw is the plan that <em>runs.</em></h2>
            <p>Compiled once, checkpointed at every step, resumed after a crash, on infrastructure you control.</p>
          </div>
          <div className="auth-proof"><span><Icon name="shield" size={13} /> Self-hosted</span><span><Icon name="activity" size={13} /> Live execution stream</span></div>
        </section>
      </ParticleReveal>
      <section className="auth-form-side">
        <div className="auth-card">
          <p className="eyebrow">Current deployment</p>
          <h1>Welcome back</h1>
          <p>Sign in to manage workflows and inspect executions on this deployment.</p>
          <form onSubmit={onSubmit} className="auth-form">
          <Input
            label="Email"
            type="email"
            value={email}
            onChange={(event) => setEmail(event.target.value)}
            required
            autoComplete="email"
            autoFocus
          />
          <Input
            label="Password"
            type="password"
            value={password}
            onChange={(event) => setPassword(event.target.value)}
            required
            autoComplete="current-password"
          />
          {error !== null && <ErrorBanner message={error} />}
          <Button type="submit" disabled={busy} className="auth-submit">
            {busy ? 'Signing in…' : 'Sign in'}
          </Button>
          </form>
          <p className="auth-alt">
          No accounts yet?{' '}
            <Link to="/bootstrap">Set up the first administrator</Link>
          </p>
        </div>
      </section>
    </div>
  )
}
