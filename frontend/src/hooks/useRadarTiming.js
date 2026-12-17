import { useEffect, useRef, useState } from 'react'
import { canMergeTimingDelta, mergeTiming, radarTimingQuery } from '../utils/radarTiming.js'

export const RADAR_TIMING_POLL_MS = 5_000

// One radar's own timing (/api/radar/tracks/{id}/timing), polled every 5 s while the page is
// visible: the first read is whole, later reads ask only for bursts newer than those held.
// data: the timing, or null; failed: whether the latest read failed.
export function useRadarTiming(radarId) {
  const [state, setState] = useState({ data: null, failed: false })
  const held = useRef(null)

  useEffect(() => {
    held.current = null
    setState({ data: null, failed: false })
    if (radarId == null) return undefined
    let cancelled = false
    let timer = null
    let controller = null

    const read = async () => {
      if (document.hidden) {
        timer = setTimeout(read, RADAR_TIMING_POLL_MS)
        return
      }
      controller = new AbortController()
      const getTiming = async (query) => {
        const response = await fetch(`/api/radar/tracks/${radarId}/timing?${query}`, { signal: controller.signal })
        if (!response.ok) throw new Error(`HTTP ${response.status}`)
        return response.json()
      }
      try {
        let next = await getTiming(radarTimingQuery(radarId, held.current))
        if (cancelled) return
        // A server downgraded between polls can ignore cursor_epoch and
        // send an unscoped delta. Ask again for a full replay before using it.
        if (next.cursor?.delta && !canMergeTimingDelta(held.current, next)) {
          held.current = null
          setState({ data: null, failed: false })
          next = await getTiming(radarTimingQuery(radarId, null))
          if (next.cursor?.delta) throw new Error('Expected a full radar timing replay')
        }
        if (cancelled) return
        held.current = mergeTiming(held.current, next)
        setState({ data: held.current, failed: false })
      } catch (error) {
        if (cancelled || error.name === 'AbortError') return
        setState({ data: held.current, failed: true })
      }
      if (!cancelled) timer = setTimeout(read, RADAR_TIMING_POLL_MS)
    }
    read()
    return () => {
      cancelled = true
      clearTimeout(timer)
      controller?.abort()
    }
  }, [radarId])

  return state
}
