import { useSyncExternalStore } from 'react'
import { createPollingStore } from './pollingStore'

// The codes list (/api/radar/codes), shared by the Codes panel and the overview: one read every
// 30 s while either is shown. codes: the last list read, or null; search: the radar search as a
// whole; failed and loadedAt as for the radar list.
function readAnswer({ codes, search = null, fit_scheduling: fitScheduling = null }) {
  if (!Array.isArray(codes)) throw new Error('Unexpected answer')
  return { codes, search, fitScheduling }
}
const store = createPollingStore('/api/radar/codes', 30_000, readAnswer, { codes: null, search: null, fitScheduling: null })

// Reads the list again now, for every reader: after a code is marked or cleared.
export const reloadRadarCodes = store.reload
export const currentRadarCodes = store.current

export function useRadarCodes() {
  return useSyncExternalStore(store.subscribe, store.current)
}
