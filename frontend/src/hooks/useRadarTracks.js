import { useSyncExternalStore } from 'react'

// The radar list (/api/radar/tracks), read once for the whole radar page. The Radars panel and
// the selected code's overview used to poll it separately, a minute and 10 s apart, so after a
// pin change they could disagree. Every reader now sees the same snapshot, polled every 10 s
// while any is mounted (often enough to keep each radar's beam model current), and reload()
// refreshes it for all of them at once.

const API_BASE = import.meta.env.PROD ? '' : 'http://localhost:8000'
export const RADAR_TRACKS_POLL_MS = 10_000
// A read that has not answered by then counts as failed, so one stalled request cannot hold up
// every later poll and the reload after a pin is saved.
const READ_TIMEOUT_MS = 20_000

// radars: the last list read, or null; failed: whether the latest read failed; loadedAt: when
// the list shown was read (ms), so a reader can say how old it is.
let snapshot = { radars: null, failed: false, loadedAt: null }
const listeners = new Set()
let timer = null
let inflight = null

function publish(next) {
  snapshot = next
  for (const listener of listeners) listener()
}

function load() {
  if (inflight) return inflight
  inflight = (async () => {
    try {
      const response = await fetch(`${API_BASE}/api/radar/tracks`, { signal: AbortSignal.timeout(READ_TIMEOUT_MS) })
      if (!response.ok) throw new Error(`HTTP ${response.status}`)
      const { tracks } = await response.json()
      publish({ radars: tracks, failed: false, loadedAt: Date.now() })
      return true
    } catch {
      publish({ ...snapshot, failed: true })
      return false
    } finally {
      inflight = null
    }
  })()
  return inflight
}

// Reads the list again now, for every reader. A read already under way may have started before
// the change that prompted this, so a fresh one follows it. Resolves to whether the read worked.
export function reloadRadarTracks() {
  return inflight ? inflight.then(() => load()) : load()
}

function subscribe(listener) {
  listeners.add(listener)
  if (listeners.size === 1) {
    load()
    timer = setInterval(load, RADAR_TRACKS_POLL_MS)
  }
  return () => {
    listeners.delete(listener)
    if (listeners.size === 0) {
      clearInterval(timer)
      timer = null
    }
  }
}

function current() {
  return snapshot
}

export function useRadarTracks() {
  return useSyncExternalStore(subscribe, current)
}
