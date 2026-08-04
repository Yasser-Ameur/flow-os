import { EmptyState } from './ui'

export function Placeholder({ title, hint }: { title: string; hint?: string }) {
  return (
    <div className="p-8">
      <EmptyState title={title} hint={hint} />
    </div>
  )
}
