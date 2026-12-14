import { useEffect, useState, useSyncExternalStore } from 'react'
import { createPollingStore } from './pollingStore'

// The radar change history (/api/radar/events), newest first. The overview's list reads the
// latest 200, once a minute while shown.
const store = createPollingStore('/api/radar/events?limit=200', 60_000, ({ events }) => ({ events }), { events: null })

export function useRadarEvents() {
  return useSyncExternalStore(store.subscribe, store.current)
}

const API_BASE = import.meta.env.PROD ? '' : 'http://localhost:8000'

// One radar's own history, for its detail panel: read when it opens, then once a minute.
export function useRadarHistory(radarId) {
  const [state, setState] = useState({ events: null, failed: false })
  useEffect(() => {
    const controller = new AbortController()
    async function load() {
      try {
        const signal = AbortSignal.any([controller.signal, AbortSignal.timeout(20_000)])
        const response = await fetch(`${API_BASE}/api/radar/events?radar=${radarId}&limit=50`, { signal })
        if (!response.ok) throw new Error(`HTTP ${response.status}`)
        const { events } = await response.json()
        setState({ events, failed: false })
      } catch {
        if (!controller.signal.aborted) setState(previous => ({ ...previous, failed: true }))
      }
    }
    load()
    const id = setInterval(load, 60_000)
    return () => {
      controller.abort()
      clearInterval(id)
    }
  }, [radarId])
  return state
}
