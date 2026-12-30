/** Calls work(signal); the signal ends it after `ms`, or as soon as `outer` is aborted. */
export async function within(ms, outer, work) {
  const controller = new AbortController()
  const stop = () => controller.abort()
  if (outer?.aborted) stop()
  outer?.addEventListener('abort', stop)
  const timer = setTimeout(stop, ms)
  try {
    return await work(controller.signal)
  } finally {
    clearTimeout(timer)
    outer?.removeEventListener('abort', stop)
  }
}

/**
 * Calls read(signal) now and again `ms` after each answer, so an older answer never follows a newer
 * one. A read that takes longer than `timeoutMs` has failed. Rests while the page is hidden.
 * Returns the function that stops it; after that neither onData nor onError is called.
 */
export function poll(read, { ms, timeoutMs = 20_000, onData, onError = () => {} }) {
  const stopped = new AbortController()
  let timer
  let busy = false
  async function next() {
    clearTimeout(timer)
    if (busy || document.hidden) return
    busy = true
    let report
    try {
      const data = await within(timeoutMs, stopped.signal, read)
      report = () => onData(data)
    } catch (error) {
      report = () => onError(error)
    }
    busy = false
    if (stopped.signal.aborted) return
    timer = setTimeout(next, ms)
    report()
  }
  document.addEventListener('visibilitychange', next)
  next()
  return () => {
    stopped.abort()
    clearTimeout(timer)
    document.removeEventListener('visibilitychange', next)
  }
}
