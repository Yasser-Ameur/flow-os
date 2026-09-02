import { ThinkingOrb } from 'thinking-orbs'
import { useEffect, useId, useRef } from 'react'
import type { ButtonHTMLAttributes, InputHTMLAttributes, ReactNode, SelectHTMLAttributes } from 'react'
import { createPortal } from 'react-dom'

import { Icon } from './icons'

type ButtonVariant = 'primary' | 'secondary' | 'danger' | 'ghost'

interface ButtonProps extends ButtonHTMLAttributes<HTMLButtonElement> {
  variant?: ButtonVariant
}

const BUTTON_STYLES: Record<ButtonVariant, string> = {
  primary: 'button-primary',
  secondary: 'button-secondary',
  danger: 'button-danger',
  ghost: 'button-ghost',
}

export function Button({ variant = 'primary', className = '', type = 'button', ...props }: ButtonProps) {
  return <button type={type} className={`button-base ${BUTTON_STYLES[variant]} ${className}`} {...props} />
}

interface InputProps extends InputHTMLAttributes<HTMLInputElement> {
  label?: string
  hint?: string
}

export function Input({ label, hint, className = '', ...props }: InputProps) {
  return (
    <label className="field-group">
      {label !== undefined && <span className="field-label">{label}</span>}
      <input className={`field-control ${className}`} {...props} />
      {hint !== undefined && <span className="field-hint">{hint}</span>}
    </label>
  )
}

interface SelectProps extends SelectHTMLAttributes<HTMLSelectElement> {
  label?: string
}

export function Select({ label, className = '', children, ...props }: SelectProps) {
  return (
    <label className="field-group">
      {label !== undefined && <span className="field-label">{label}</span>}
      <span className="select-wrap">
        <select className={`field-control appearance-none pr-9 ${className}`} {...props}>{children}</select>
        <Icon name="chevronDown" size={14} className="select-chevron" />
      </span>
    </label>
  )
}

export function Card({ className = '', children }: { className?: string; children: ReactNode }) {
  return <div className={`surface-card ${className}`}>{children}</div>
}

export function Spinner({ label = 'Loading' }: { label?: string }) {
  return <ThinkingOrb state="working" size={20} theme="dark" aria-label={label} />
}

const BADGE_COLORS: Record<string, string> = {
  slate: 'badge-neutral',
  green: 'badge-success',
  amber: 'badge-running',
  red: 'badge-danger',
  indigo: 'badge-accent',
}

export function Badge({ color = 'slate', children }: { color?: string; children: ReactNode }) {
  return (
    <span className={`badge ${BADGE_COLORS[color] ?? BADGE_COLORS.slate}`}>
      <span className="badge-dot" aria-hidden="true" />
      {children}
    </span>
  )
}

export function EmptyState({ title, hint }: { title: string; hint?: string }) {
  return (
    <div className="empty-state">
      <span className="empty-state-icon" aria-hidden="true"><Icon name="spark" size={20} /></span>
      <p className="empty-state-title">{title}</p>
      {hint !== undefined && <p className="empty-state-hint">{hint}</p>}
    </div>
  )
}

export function ErrorBanner({ message }: { message: string }) {
  return (
    <div className="error-banner" role="alert">
      <span className="error-mark" aria-hidden="true">!</span>
      <span>{message}</span>
    </div>
  )
}

export function Modal({ title, onClose, children, dismissible = true, variant = 'dialog' }: { title: string; onClose: () => void; children: ReactNode; dismissible?: boolean; variant?: 'dialog' | 'drawer' }) {
  const panelRef = useRef<HTMLDivElement>(null)
  const titleId = useId()
  const onCloseRef = useRef(onClose)
  const dismissibleRef = useRef(dismissible)
  onCloseRef.current = onClose
  dismissibleRef.current = dismissible

  useEffect(() => {
    const previousFocus = document.activeElement instanceof HTMLElement ? document.activeElement : null
    const root = document.getElementById('root')
    const previousOverflow = document.body.style.overflow
    const previousAriaHidden = root?.getAttribute('aria-hidden') ?? null
    document.body.style.overflow = 'hidden'
    if (root !== null) {
      root.inert = true
      root.setAttribute('aria-hidden', 'true')
    }
    const panel = panelRef.current
    const selector = 'button:not(:disabled), input:not(:disabled), select:not(:disabled), textarea:not(:disabled), a[href], [tabindex]:not([tabindex="-1"])'
    const focusable = panel?.querySelector<HTMLElement>(selector)
    window.setTimeout(() => (focusable ?? panel)?.focus(), 0)

    function onKeyDown(event: KeyboardEvent) {
      if (event.key === 'Escape') {
        if (dismissibleRef.current) {
          event.preventDefault()
          onCloseRef.current()
        }
        return
      }
      if (event.key !== 'Tab' || panel === null) return
      const elements = Array.from(panel.querySelectorAll<HTMLElement>(selector))
      if (elements.length === 0) {
        event.preventDefault()
        panel.focus()
        return
      }
      const first = elements[0]
      const last = elements[elements.length - 1]
      if (event.shiftKey && document.activeElement === first) {
        event.preventDefault()
        last?.focus()
      } else if (!event.shiftKey && document.activeElement === last) {
        event.preventDefault()
        first?.focus()
      }
    }

    document.addEventListener('keydown', onKeyDown)
    return () => {
      document.removeEventListener('keydown', onKeyDown)
      document.body.style.overflow = previousOverflow
      if (root !== null) {
        root.inert = false
        if (previousAriaHidden === null) root.removeAttribute('aria-hidden')
        else root.setAttribute('aria-hidden', previousAriaHidden)
      }
      previousFocus?.focus()
    }
  }, [])

  return createPortal(
    <div className="modal-backdrop" role="dialog" aria-modal="true" aria-labelledby={titleId} onClick={() => { if (dismissibleRef.current) onCloseRef.current() }}>
      <div ref={panelRef} className={`modal-panel${variant === 'drawer' ? ' modal-panel--drawer' : ''}`} tabIndex={-1} onClick={(event) => event.stopPropagation()}>
        <div className="modal-header">
          <div>
            <p className="eyebrow">FlowOS control plane</p>
            <h2 id={titleId}>{title}</h2>
          </div>
          <button type="button" onClick={() => onCloseRef.current()} disabled={!dismissible} className="icon-button" aria-label="Close dialog"><Icon name="x" size={17} /></button>
        </div>
        <div className="modal-body">{children}</div>
      </div>
    </div>,
    document.body,
  )
}

export function ConfirmDialog({
  title,
  description,
  confirmLabel,
  busy = false,
  onConfirm,
  onClose,
}: {
  title: string
  description: string
  confirmLabel: string
  busy?: boolean
  onConfirm: () => void
  onClose: () => void
}) {
  return (
    <Modal title={title} onClose={onClose} dismissible={!busy}>
      <p className="confirm-copy">{description}</p>
      <div className="confirm-actions">
        <Button variant="ghost" onClick={onClose} disabled={busy}>Cancel</Button>
        <Button variant="danger" onClick={onConfirm} disabled={busy}>
          {busy ? <Spinner label={confirmLabel} /> : confirmLabel}
        </Button>
      </div>
    </Modal>
  )
}

export function PageHeader({ eyebrow, title, description, actions }: { eyebrow?: string; title: string; description: string; actions?: ReactNode }) {
  return (
    <div className="page-header">
      <div>
        {eyebrow !== undefined && <p className="eyebrow">{eyebrow}</p>}
        <h1>{title}</h1>
        <p className="page-description">{description}</p>
      </div>
      {actions !== undefined && <div className="page-actions">{actions}</div>}
    </div>
  )
}
