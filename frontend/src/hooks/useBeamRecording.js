import { useEffect, useState } from 'react'

const SECOND = 1e6
export const RECORDING_US = 120 * SECOND

// Keep model revisions by receiver time, including periods without a usable list.
// Replaying old replies with today's site or phase would change their attribution.
export function useBeamRecording(view, radars, receiver, confirmedCount) {
  const [history, setHistory] = useState([])
  const [stale, setStale] = useState(false)
  useEffect(() => {
    if (!view.nowUs) return
    setStale(false)
    const timer = setTimeout(() => setStale(true), 2000)
    return () => clearTimeout(timer)
  }, [view.nowUs])
  useEffect(() => {
    if (!view.nowUs) return
    setHistory(previous => {
      const last = previous.at(-1)
      const reset = !last || view.nowUs < last.start
      const losses = (view.skipped ?? 0) + (view.sampledOut ?? 0)
      const gap = losses > (last?.losses ?? 0)
      if (!reset && !gap && last.radars === radars && last.receiver === receiver && last.confirmedCount === confirmedCount) return previous
      const next = reset ? [] : previous.slice()
      while (next.length > 1 && next[1].start < view.nowUs - RECORDING_US - SECOND) next.shift()
      next.push({
        start: reset ? view.events[0]?.arrival_us ?? view.nowUs : view.nowUs,
        backfill: reset && view.events.length ? view.nowUs : null,
        radars, receiver, confirmedCount, gap, losses,
      })
      return next
    })
  }, [view, radars, receiver, confirmedCount])
  return { history, stale }
}
