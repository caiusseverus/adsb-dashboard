import { useSyncExternalStore } from 'react'
import { createPollingStore } from './pollingStore'
import { splitCopies } from '../utils/radarList'

// The radar list (/api/radar/tracks), read once for the whole radar page. The Radars panel and
// the selected code's overview used to poll it separately, a minute and 10 s apart, so after a
// pin change they could disagree. Every reader now sees the same snapshot, polled every 10 s
// while any is mounted (often enough to keep each radar's beam model current), and reload()
// refreshes it for all of them at once.

export const RADAR_TRACKS_POLL_MS = 10_000

// radars: the last list read, or null, without the copies of other radars, which are in copies; failed: whether the latest read failed; loadedAt: when
// the list shown was read (ms), so a reader can say how old it is.
const store = createPollingStore('/api/radar/tracks', RADAR_TRACKS_POLL_MS, ({ tracks }) => splitCopies(tracks), { radars: null, copies: null })

export const reloadRadarTracks = store.reload

export function useRadarTracks() {
  return useSyncExternalStore(store.subscribe, store.current)
}
