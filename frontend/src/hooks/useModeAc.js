import { useSyncExternalStore } from 'react'
import { createPollingStore } from './pollingStore'
import { MODE_AC_PATH, modeAcSite } from '../utils/modeAc'

const off = { tracks: [], status: {}, enabled: false }
const store = createPollingStore(MODE_AC_PATH, 30_000, data => ({
  ...data,
  tracks: data.tracks.map(modeAcSite),
}), off)

// Do not re-render Radar Finder on each disabled status check.
function current() {
  const data = store.current()
  return data.enabled || data.tracks.length ? data : off
}

export const reloadModeAc = store.reload

export function useModeAc() {
  return useSyncExternalStore(store.subscribe, current)
}
