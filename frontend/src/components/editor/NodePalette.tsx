import type { NodeManifestRead } from '../../api/types'

interface NodePaletteProps {
  manifests: NodeManifestRead[]
  disabled: boolean
  onAdd: (nodeType: string, displayName: string) => void
}

export function NodePalette({ manifests, disabled, onAdd }: NodePaletteProps) {
  if (manifests.length === 0) {
    return <p className="px-3 text-xs text-slate-500">No node types registered.</p>
  }
  return (
    <div className="flex flex-col gap-1">
      <p className="px-3 pb-1 text-xs font-medium uppercase tracking-wide text-slate-500">
        Node palette
      </p>
      {manifests.map((manifest) => (
        <button
          key={manifest.node_type}
          type="button"
          disabled={disabled}
          onClick={() => onAdd(manifest.node_type, manifest.display_name)}
          className="flex flex-col gap-0.5 rounded-md px-3 py-2 text-left transition-colors hover:bg-slate-800 disabled:cursor-not-allowed disabled:opacity-50"
          title={manifest.description}
        >
          <span className="text-sm font-medium text-slate-200">{manifest.display_name}</span>
          <span className="font-mono text-xs text-slate-500">{manifest.node_type}</span>
        </button>
      ))}
    </div>
  )
}
