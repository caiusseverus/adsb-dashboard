import { useEffect, useState } from 'react'
import { within } from '../utils/timed'

// The first terrain read may have to download the tiles.
const HISTORY_TIMEOUT_MS = 60_000
const TERRAIN_TIMEOUT_MS = 300_000

// Key the response to the requested URL so even the render before effect cleanup
// cannot display another time window's data.
export function useSkyData(url, history = false) {
  const [result, setResult] = useState(null)
  const [attempt, setAttempt] = useState(0)
  useEffect(() => {
    if (!url) return
    const controller = new AbortController()
    const { signal } = controller
    let timer
    async function load() {
      try {
        const [response, data] = await within(history ? HISTORY_TIMEOUT_MS : TERRAIN_TIMEOUT_MS, signal, async limited => {
          const response = await fetch(url, { signal: limited })
          return [response, await response.json()]
        })
        if (signal.aborted) return
        const valid = history ? Array.isArray(data?.points)
          : data?.profiles?.length === 4 && data.profiles.every(row => row?.length === 360)
        if (!response.ok || !valid) {
          const error = typeof data?.detail === 'string' ? data.detail : 'failed'
          setResult({ url, error, receiverAlt: data?.receiver_alt_ft })
        } else setResult({ url, data, receiverAlt: data.receiver_alt_ft })
      } catch {
        if (!signal.aborted) setResult({ url, error: 'failed' })
      }
      if (history && !signal.aborted) timer = setTimeout(load, 300000)
    }
    load()
    return () => {
      controller.abort()
      clearTimeout(timer)
    }
  }, [url, attempt, history])
  const current = result?.url === url ? result : null
  return { ...current, loading: !!url && !current, retry: () => {
    setResult(null)
    setAttempt(n => n + 1)
  } }
}
