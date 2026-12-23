import { usePreference } from './usePreference'
import { filters } from '../utils/liveFilters'

const key = 'live.table.v1'
export const clearFilters = { active: [], range: '', altitude: '' }

export function useTableSettings(columns) {
  const defaults = { ...clearFilters, sortCol: 'range_nm', sortAsc: true, hidden: [] }
  const [saved, save] = usePreference(key, defaults, value => value && columns.some(c => c.key === value.sortCol) &&
    Array.isArray(value.hidden) && Array.isArray(value.active) && value.active.every(k => Object.hasOwn(filters, k)))
  const settings = { ...defaults, ...saved }

  const update = changes => save(old => ({ ...old, ...changes }))
  return [settings, update]
}
