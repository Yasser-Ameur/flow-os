import { useMemo, useState } from 'react'

import type { NodeManifestRead } from '../../api/types'
import { Icon } from '../icons'
import { nodeVisual } from './nodeVisual'

interface NodePaletteProps {
  manifests: NodeManifestRead[]
  disabled: boolean
  onAdd: (nodeType: string, displayName: string) => void
}

export function NodePalette({ manifests, disabled, onAdd }: NodePaletteProps) {
  const [query, setQuery] = useState('')
  const groups = useMemo(() => {
    const normalized = query.trim().toLowerCase()
    const visible = normalized === '' ? manifests : manifests.filter((manifest) =>
      `${manifest.display_name} ${manifest.node_type} ${manifest.category}`.toLowerCase().includes(normalized),
    )
    return visible.reduce<Record<string, NodeManifestRead[]>>((current, manifest) => {
      const category = manifest.category || 'Core'
      current[category] = [...(current[category] ?? []), manifest]
      return current
    }, {})
  }, [manifests, query])

  return (
    <div>
      <div className="panel-heading"><strong>Nodes</strong><span>{manifests.length}</span></div>
      <label className="node-search">
        <Icon name="search" size={13} />
        <input value={query} onChange={(event) => setQuery(event.target.value)} placeholder="Search nodes…" aria-label="Search nodes" />
      </label>
      {manifests.length === 0 ? (
        <p className="palette-empty">No node types registered.</p>
      ) : Object.keys(groups).length === 0 ? (
        <p className="palette-empty">No nodes match “{query}”.</p>
      ) : (
        <div className="palette-list">
          {Object.entries(groups).sort(([a], [b]) => a.localeCompare(b)).map(([category, items]) => (
            <div key={category}>
              <p className="palette-category">{category}</p>
              {items.map((manifest) => {
                const visual = nodeVisual(manifest.node_type, manifest.category)
                return (
                  <button key={manifest.node_type} type="button" disabled={disabled} onClick={() => onAdd(manifest.node_type, manifest.display_name)} className={`palette-item node-tone-${visual.tone}`} title={manifest.description}>
                    <span className="palette-icon"><Icon name={visual.icon} size={14} /></span>
                    <span className="palette-copy"><strong>{manifest.display_name}</strong><span>{manifest.node_type}</span></span>
                    <Icon name="plus" size={13} className="palette-plus" />
                  </button>
                )
              })}
            </div>
          ))}
        </div>
      )}
    </div>
  )
}
