import { useCallback, useEffect, useRef, useState } from 'react'
import { requestJson } from './serverError.js'

const RETRY_MS = 30_000

/**
 * What is known after a request ends. A failure keeps what was read before under the same key,
 * so that old data stays in view with its time; data of another key is never kept.
 */
export function settle(previous, key, outcome, now) {
  if (!('error' in outcome)) return { key, data: outcome.data, at: now, error: null }
  const kept = previous?.key === key ? previous : {}
  return { key, data: kept.data, at: kept.at, error: outcome.error }
}

const readJson = (url, signal) => requestJson(url, 'GET', undefined, signal)

/**
 * Reads a URL, and reads it again when it or `refresh` changes. Draw the result with RequestState.
 *
 * Returns data (undefined until known), at (when it was read, in ms), error (why the latest read
 * failed; data may still hold an older answer), loading (nothing to show yet), polling, retry and
 * waiting(), whether a read is under way now.
 *
 * url       null reads nothing
 * key       what the data belongs to, if more than the URL; a new key drops the old data
 * pollMs    read again this long after each answer, sooner after a failure
 * delayMs   wait before asking, for a URL that follows typing
 * load      (url, signal) => data, throwing an Error to show; must be the same function each time
 */
export function useResource(url, {
  key = url, refresh = 0, pollMs = 0, delayMs = 0, timeoutMs = 60_000, load = readJson,
} = {}) {
  const [state, setState] = useState(null)
  const [attempt, setAttempt] = useState(0)
  const reading = useRef(false)

  useEffect(() => {
    if (!url) return
    const controller = new AbortController()
    const { signal } = controller
    let timeout
    let replaced = false
    reading.current = true
    const start = setTimeout(async () => {
      timeout = setTimeout(() => controller.abort('timeout'), timeoutMs)
      let outcome
      try {
        outcome = { data: await load(url, signal) }
      } catch (error) {
        outcome = { error: signal.reason === 'timeout' ? 'the server took too long to answer' : error.message }
      }
      clearTimeout(timeout)
      // Also after a timeout: a loader may end long after it was told to.
      if (replaced) return
      reading.current = false
      setState(previous => settle(previous, key, outcome, Date.now()))
    }, delayMs)
    return () => {
      replaced = true
      reading.current = false
      clearTimeout(start)
      clearTimeout(timeout)
      controller.abort()
    }
  }, [url, key, refresh, attempt, delayMs, timeoutMs, load])

  const current = url && state?.key === key ? state : null
  useEffect(() => {
    if (!pollMs || !current) return
    const timer = setTimeout(() => setAttempt(n => n + 1), current.error ? Math.min(pollMs, RETRY_MS) : pollMs)
    return () => clearTimeout(timer)
  }, [current, pollMs])

  const retry = useCallback(() => {
    // With nothing to show, go back to "Loading".
    setState(previous => previous?.data === undefined ? null : previous)
    setAttempt(n => n + 1)
  }, [])

  const waiting = useCallback(() => reading.current, [])
  return {
    data: current?.data, at: current?.at, error: current?.error ?? null,
    loading: !!url && !current, polling: pollMs > 0, retry, waiting,
  }
}
