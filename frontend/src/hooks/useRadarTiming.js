import { useEffect, useRef, useState } from 'react'
import { mergeTiming } from '../utils/radarTiming.js'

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
      const since = held.current?.id === radarId ? held.current.cursor?.seq ?? 0 : 0
      try {
        const response = await fetch(`/api/radar/tracks/${radarId}/timing?since_seq=${since}`, { signal: controller.signal })
        if (!response.ok) throw new Error(`HTTP ${response.status}`)
        const next = await response.json()
        if (cancelled) return
        held.current = mergeTiming(held.current, next)
        setState({ data: held.current, failed: false })
      } catch (error) {
        if (cancelled || error.name === 'AbortError') return
        setState(previous => ({ ...previous, failed: true }))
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
