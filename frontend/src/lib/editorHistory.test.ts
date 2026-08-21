import { describe, expect, it } from 'vitest'

import { createHistory, recordHistory, redoHistory, undoHistory } from './editorHistory'

describe('editor history', () => {
  it('undoes and redoes named graph mutations', () => {
    const initial = createHistory({ name: 'v1', nodes: 1, config: { retries: 1 } })
    const changed = recordHistory(initial, { name: 'v2', nodes: 2, config: { retries: 3 } })
    expect(undoHistory(changed).present).toEqual({ name: 'v1', nodes: 1, config: { retries: 1 } })
    expect(redoHistory(undoHistory(changed)).present).toEqual({ name: 'v2', nodes: 2, config: { retries: 3 } })
  })

  it('clears redo after a divergent mutation and bounds history', () => {
    let history = createHistory(0, 2)
    history = recordHistory(history, 1)
    history = recordHistory(history, 2)
    history = recordHistory(history, 3)
    expect(history.past).toEqual([1, 2])
    history = undoHistory(history)
    history = recordHistory(history, 9)
    expect(history.future).toEqual([])
  })
})
