import { useEffect, useState } from 'react'

const API_BASE = import.meta.env.PROD ? '' : 'http://localhost:8000'
const NOTHING = { data: null, failed: false }

/** What the API gives at path: read at once, then every minute. A null path reads nothing. */
export function useEachMinute(path) {
  const [state, setState] = useState({ path, ...NOTHING })
  useEffect(() => {
    if (path == null) return
    const controller = new AbortController()
    async function load() {
      try {
        const signal = AbortSignal.any([controller.signal, AbortSignal.timeout(20_000)])
        const response = await fetch(`${API_BASE}${path}`, { signal })
        if (!response.ok) throw new Error(`HTTP ${response.status}`)
        const data = await response.json()
        if (!controller.signal.aborted) setState({ path, data, failed: false })
      } catch {
        if (!controller.signal.aborted) setState(previous => ({ path, data: previous.path === path ? previous.data : null, failed: true }))
      }
    }
    load()
    const id = setInterval(load, 60_000)
    return () => {
      controller.abort()
      clearInterval(id)
    }
  }, [path])
  return state.path === path ? state : NOTHING // never the last one's data under another path
}
