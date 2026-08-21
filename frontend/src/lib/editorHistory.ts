export interface EditorHistory<T> {
  past: T[]
  present: T
  future: T[]
  limit: number
}

export function createHistory<T>(present: T, limit = 50): EditorHistory<T> {
  return { past: [], present, future: [], limit }
}

export function recordHistory<T>(history: EditorHistory<T>, next: T): EditorHistory<T> {
  return {
    ...history,
    past: [...history.past, history.present].slice(-history.limit),
    present: next,
    future: [],
  }
}

export function undoHistory<T>(history: EditorHistory<T>): EditorHistory<T> {
  const previous = history.past.at(-1)
  if (previous === undefined) return history
  return {
    ...history,
    past: history.past.slice(0, -1),
    present: previous,
    future: [history.present, ...history.future].slice(0, history.limit),
  }
}

export function redoHistory<T>(history: EditorHistory<T>): EditorHistory<T> {
  const next = history.future[0]
  if (next === undefined) return history
  return {
    ...history,
    past: [...history.past, history.present].slice(-history.limit),
    present: next,
    future: history.future.slice(1),
  }
}

