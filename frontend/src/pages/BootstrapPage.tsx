import { useState } from 'react'
import type { FormEvent } from 'react'
import { Link, useNavigate } from 'react-router-dom'

import { ApiError } from '../api/client'
import { Button, ErrorBanner, Input } from '../components/ui'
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
    <div className="flex min-h-screen flex-col items-center justify-center bg-slate-950 px-4 text-slate-100">
      <div className="w-full max-w-sm">
        <h1 className="text-3xl font-semibold tracking-tight">Set up FlowOS</h1>
        <p className="mt-1 text-sm text-slate-400">
          This deployment has no accounts yet. The first account becomes an administrator.
        </p>
        <form onSubmit={onSubmit} className="mt-8 flex flex-col gap-4">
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
          <Button type="submit" disabled={busy}>
            {busy ? 'Creating…' : 'Create administrator account'}
          </Button>
        </form>
        <p className="mt-6 text-center text-xs text-slate-500">
          Already set up?{' '}
          <Link to="/login" className="text-indigo-400 hover:text-indigo-300">
            Sign in
          </Link>
        </p>
      </div>
    </div>
  )
}
