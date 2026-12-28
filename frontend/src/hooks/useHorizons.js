import { useEffect, useState } from 'react'

const API_BASE = import.meta.env.PROD ? '' : 'http://localhost:8000'
const NEW_POLL_MS = 10_000 // while radars are still being worked out
const STUCK_POLL_MS = 60_000 // when only those without elevation data are left, or the read failed
const NOTHING = { altFt: null, ranges: null, left: 0, waiting: 0, error: false, off: false }

// How far each located radar has a clear line of sight at an altitude (/api/radar/horizons), by
// radar and whole degree, in nautical miles. altFt: null asks for nothing. places: a text that
// changes when the radars do, to ask again. The last answer stays until the next one is there.
export function useHorizons(altFt, places) {
  const [state, setState] = useState(NOTHING)
  useEffect(() => {
    if (altFt == null) {
      setState(NOTHING)
      return
    }
    const stop = new AbortController()
    let timer
    async function load() {
      let wait = STUCK_POLL_MS
      try {
        const response = await fetch(`${API_BASE}/api/radar/horizons?alt_ft=${altFt}`,
          { signal: AbortSignal.any ? AbortSignal.any([stop.signal, AbortSignal.timeout(20_000)]) : stop.signal })
        if (response.status === 503) {
          setState({ ...NOTHING, off: true })
          return
        }
        if (!response.ok) throw new Error(`HTTP ${response.status}`)
        const { alt_ft, ranges, left, failed } = await response.json()
        if (stop.signal.aborted) return
        setState({ altFt: alt_ft, ranges, left, waiting: failed, error: false, off: false })
        if (!left) return
        if (left > failed) wait = NEW_POLL_MS
      } catch {
        if (stop.signal.aborted) return
        setState(old => ({ ...old, error: true }))
        wait = NEW_POLL_MS
      }
      timer = setTimeout(load, wait)
    }
    load()
    return () => { stop.abort(); clearTimeout(timer) }
  }, [altFt, places])
  return state
}
