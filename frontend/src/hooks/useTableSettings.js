import { useState } from 'react'
import { filters } from '../utils/liveFilters'

const key = 'live.table.v1'
export const clearFilters = { active: [], range: '', altitude: '' }

export function useTableSettings(columns) {
  const defaults = { ...clearFilters, sortCol: 'range_nm', sortAsc: true, hidden: [] }
  const [settings, setSettings] = useState(() => {
    try {
      const saved = JSON.parse(localStorage.getItem(key))
      if (!saved || !columns.some(c => c.key === saved.sortCol) ||
          !Array.isArray(saved.hidden) || !Array.isArray(saved.active) ||
          !saved.active.every(k => Object.hasOwn(filters, k))) return defaults
      return { ...defaults, ...saved }
    } catch { return defaults }
  })

  function update(changes) {
    const next = { ...settings, ...changes }
    setSettings(next)
    try { localStorage.setItem(key, JSON.stringify(next)) }
    catch { /* Storage may be disabled. */ }
  }
  return [settings, update]
}
