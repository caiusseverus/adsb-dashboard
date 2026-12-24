import { useSyncExternalStore } from 'react'
import { createPollingStore } from './pollingStore'
import { useEachMinute } from './useEachMinute'

// The radar change history (/api/radar/events), newest first. The overview's list reads the
// latest 200, once a minute while shown.
const store = createPollingStore('/api/radar/events?limit=200', 60_000, ({ events }) => ({ events }), { events: null })

export function useRadarEvents() {
  return useSyncExternalStore(store.subscribe, store.current)
}

// One radar's own history, for its detail panel.
export function useRadarHistory(radarId) {
  const { data, failed } = useEachMinute(`/api/radar/events?radar=${radarId}&limit=50`)
  return { events: data?.events ?? null, failed }
}
