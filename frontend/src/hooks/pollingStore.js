// A read shared by every component on the page: polled while any of them is mounted, with one
// snapshot they all see. Used for the radar list and the codes list, which several panels read.

const API_BASE = import.meta.env.PROD ? '' : 'http://localhost:8000'
// A read that has not answered by then counts as failed, so one stalled request cannot hold up
// every later poll, or a reload after a change.
const READ_TIMEOUT_MS = 20_000

// path: the API path; pollMs: how often to read; parse: the JSON body to the fields the
// snapshot keeps, which also hold failed (whether the latest read failed) and loadedAt (when
// the data shown was read, in ms) once a read has worked.
export function createPollingStore(path, pollMs, parse, empty) {
  let snapshot = { ...empty, failed: false, loadedAt: null }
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
        const response = await fetch(`${API_BASE}${path}`, { signal: AbortSignal.timeout(READ_TIMEOUT_MS) })
        if (!response.ok) throw new Error(`HTTP ${response.status}`)
        publish({ ...parse(await response.json()), failed: false, loadedAt: Date.now() })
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

  // Reads again now, for every reader. A read already under way may have started before the
  // change that prompted this, so a fresh one follows it. Resolves to whether the read worked.
  function reload() {
    return inflight ? inflight.then(() => load()) : load()
  }

  function subscribe(listener) {
    listeners.add(listener)
    if (listeners.size === 1) {
      load()
      timer = setInterval(load, pollMs)
    }
    return () => {
      listeners.delete(listener)
      if (listeners.size === 0) {
        clearInterval(timer)
        timer = null
      }
    }
  }

  return { subscribe, current: () => snapshot, reload }
}
