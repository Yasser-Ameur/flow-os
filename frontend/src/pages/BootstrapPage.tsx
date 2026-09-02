import { useState } from 'react'
import type { FormEvent } from 'react'
import { Link, useNavigate } from 'react-router-dom'

import { ApiError } from '../api/client'
import { ParticleReveal } from '../components/canvasui/ParticleReveal'
import { Button, ErrorBanner, Input } from '../components/ui'
import { Icon } from '../components/icons'
import { useAuth } from '../store/auth'

export function BootstrapPage() {
  const login = useAuth((state) => state.login)
  const navigate = useNavigate()
  const [email, setEmail] = useState('')
  const [password, setPassword] = useState('')
  const [confirm, setConfirm] = useState('')
  const [error, setError] = useState<string | null>(null)
  const [busy, setBusy] = useState(false)

  async function onSubmit(event: FormEvent) {
    event.preventDefault()
    setError(null)
    if (password !== confirm) {
      setError('passwords do not match')
      return
    }
    setBusy(true)
    try {
      await useAuth.getState().bootstrap(email, password)
      await login(email, password)
      navigate('/workflows', { replace: true })
    } catch (err) {
      if (err instanceof ApiError) {
        if (err.status === 409) {
          setError('an account already exists — sign in instead')
        } else {
          setError(err.message)
        }
      } else {
        setError('unexpected error setting up the account')
      }
    } finally {
      setBusy(false)
    }
  }

  return (
    <div className="auth-shell">
      <ParticleReveal className="auth-story-effect" radius={300} softness={0.65} size={3} scatter={28} drift={0.18} aberration={1.5} bend={4} fade={0.34} background="#0C0C0B">
        <section className="auth-story" aria-label="Deployment setup introduction">
          <div className="auth-brand"><span className="brand-mark"><Icon name="frontier" size={18} /></span> FlowOS</div>
          <div className="auth-message">
            <p className="eyebrow">First-run configuration</p>
            <h2>Own the runtime from <em>day one.</em></h2>
            <p>Create the first administrator. FlowOS records sensitive actions in this deployment's audit log.</p>
          </div>
          <div className="auth-proof"><span><Icon name="lock" size={13} /> Role-based access</span><span><Icon name="shield" size={13} /> Audited operations</span></div>
        </section>
      </ParticleReveal>
      <section className="auth-form-side">
        <div className="auth-card">
          <p className="eyebrow">Initialize deployment</p>
          <h1>Create administrator</h1>
          <p>This first account receives full control-plane access.</p>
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
            minLength={8}
            autoComplete="new-password"
          />
          <Input
            label="Confirm password"
            type="password"
            value={confirm}
            onChange={(event) => setConfirm(event.target.value)}
            required
            minLength={8}
            autoComplete="new-password"
          />
          {error !== null && <ErrorBanner message={error} />}
          <Button type="submit" disabled={busy} className="auth-submit">
            {busy ? 'Creating…' : 'Create administrator account'}
          </Button>
          </form>
          <p className="auth-alt">
          Already set up?{' '}
            <Link to="/login">Sign in</Link>
          </p>
        </div>
      </section>
    </div>
  )
}
