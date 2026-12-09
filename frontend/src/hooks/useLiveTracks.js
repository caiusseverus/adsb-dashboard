import { useEffect, useState } from 'react'

const TRACK_POLL_MS = 5000
const EMPTY_TRACKS = {}

export function mergeLiveTrackUpdates(current, update) {
  const previous = update.reset ? EMPTY_TRACKS : current
  const tracks = {}
  let changed = update.reset || Object.keys(previous).length !== Object.keys(update.first_sequences).length
  for (const [icao, firstSequence] of Object.entries(update.first_sequences)) {
    const oldPoints = previous[icao] ?? []
    const firstRetained = oldPoints.findIndex(point => point.seq >= firstSequence)
    const newPoints = update.tracks[icao] ?? []
    if (firstRetained === 0 && newPoints.length === 0) {
      tracks[icao] = oldPoints
      continue
    }
    const retained = firstRetained === -1 ? [] : oldPoints.slice(firstRetained)
    tracks[icao] = retained.concat(newPoints.filter(point => point.seq > (retained.at(-1)?.seq ?? 0)))
    changed = true
  }
  return changed ? tracks : current
}

// An empty scope watches all tracks, a specific ICAO watches just that aircraft,
// and null disables polling.
export function useLiveTracks(scope = '') {
  const [state, setState] = useState(null)
  useEffect(() => {
    if (scope == null) return
    const controller = new AbortController()
    const params = new URLSearchParams()
    if (scope) params.set('icao', scope)
    let cursor
    let timer

    async function poll() {
      if (cursor) params.set('cursor', cursor)
      else params.delete('cursor')
      try {
        const response = await fetch(`/api/tracks/updates?${params}`, { signal: controller.signal })
        if (!response.ok) return
        const update = await response.json()
        if (controller.signal.aborted) return
        cursor = update.cursor
        setState(previous => {
          const tracks = mergeLiveTrackUpdates(previous?.scope === scope ? previous.tracks : EMPTY_TRACKS, update)
          return previous?.scope === scope && tracks === previous.tracks ? previous : { scope, tracks }
        })
      } catch { /* Keep the last good history and retry with the same cursor. */ }
      finally {
        if (!controller.signal.aborted) timer = setTimeout(poll, TRACK_POLL_MS)
      }
    }

    poll()
    return () => {
      controller.abort()
      clearTimeout(timer)
    }
  }, [scope])

  return state?.scope === scope ? state.tracks : EMPTY_TRACKS
}
