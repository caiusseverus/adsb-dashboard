import { useEffect, useState } from 'react'

const API_BASE = import.meta.env.PROD ? '' : 'http://localhost:8000'
const POLL_MS = 5000 // as often as the server works them out
const IDLE_MS = 30_000 // often enough to keep it listening while nothing is chosen
const OLD_MS = 60_000 // an answer older than this says nothing about now
const NOTHING = { radars: null, listenedS: null, radarS: null, windowS: null, contacts: null, inSight: null, reason: null, failed: false }

// Which radars ask which aircraft questions by address (/api/radar/contacts). The server listens for
// them only while this asks. radars: the numbers of the radar chosen, joined by commas, or '';
// needed: whether they are shown now. A hidden page does not ask, so that the server can stop. inSight and radarS belong to the radars in the answer.
export function useContacts(radars, needed) {
  const [state, setState] = useState(NOTHING)
  useEffect(() => {
    const stop = new AbortController()
    let timer
    let busy = false
    async function load() {
      if (document.hidden || busy) return
      busy = true
      try {
        const query = radars && `?${radars.split(',').map(id => `radar=${id}`).join('&')}`
        const response = await fetch(`${API_BASE}/api/radar/contacts${query}`,
          { signal: AbortSignal.any ? AbortSignal.any([stop.signal, AbortSignal.timeout(20_000)]) : stop.signal })
        if (!response.ok) throw new Error(`HTTP ${response.status}`)
        const got = await response.json()
        if (stop.signal.aborted) return
        setState({ radars, listenedS: got.listened_s, radarS: got.radar_s, windowS: got.window_s ?? null, contacts: got.contacts,
          inSight: got.in_sight, reason: got.reason, failed: false, at: Date.now() })
      } catch {
        if (stop.signal.aborted) return
        setState(old => (Date.now() - old.at < OLD_MS ? { ...old, failed: true } : { ...NOTHING, failed: true }))
      }
      busy = false
      timer = setTimeout(load, needed ? POLL_MS : IDLE_MS)
    }
    const shown = () => { clearTimeout(timer); load() }
    document.addEventListener('visibilitychange', shown)
    load()
    return () => { document.removeEventListener('visibilitychange', shown); stop.abort(); clearTimeout(timer) }
  }, [radars, needed])
  return state
}
