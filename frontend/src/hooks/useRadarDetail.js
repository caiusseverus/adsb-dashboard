import { useEffect, useRef, useState } from 'react'

const API_BASE = import.meta.env.PROD ? '' : 'http://localhost:8000'
const READ_TIMEOUT_MS = 20_000 // a stalled read fails, so the next poll can try again

// Reads one radar's detail, and again whenever refreshKey changes (each list poll). A refresh
// never cancels a read still under way, or a slow read would never finish: it is skipped. Only
// another radar or closing the panel cancels.
export function useRadarDetail(radarId, refreshKey) {
  // loadedAt: when the detail shown was read, so a failed refresh can say how old it is.
  const [state, setState] = useState({ detail: null, failed: false, loadedAt: null })
  const controllerRef = useRef(null)
  const inflightRef = useRef(false)
  useEffect(() => {
    const controller = new AbortController()
    controllerRef.current = controller
    inflightRef.current = false
    return () => controller.abort()
  }, [radarId])
  useEffect(() => {
    const controller = controllerRef.current
    if (!controller || controller.signal.aborted || inflightRef.current) return
    inflightRef.current = true
    fetch(`${API_BASE}/api/radar/tracks/${radarId}`, { signal: AbortSignal.any([controller.signal, AbortSignal.timeout(READ_TIMEOUT_MS)]) })
      .then(response => {
        if (!response.ok) throw new Error(`HTTP ${response.status}`)
        return response.json()
      })
      .then(detail => setState({ detail, failed: false, loadedAt: Date.now() }))
      .catch(() => {
        if (!controller.signal.aborted) setState(previous => ({ ...previous, failed: true }))
      })
      .finally(() => {
        if (controllerRef.current === controller) inflightRef.current = false
      })
  }, [radarId, refreshKey])
  return state
}
