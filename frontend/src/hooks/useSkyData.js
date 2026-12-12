import { useEffect, useState } from 'react'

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
        const response = await fetch(url, { signal })
        const data = await response.json()
        if (signal.aborted) return
        const valid = history ? Array.isArray(data?.points)
          : data?.profiles?.length === 4 && data.profiles.every(row => row?.length === 360)
        if (!response.ok || !valid) {
          const error = typeof data?.detail === 'string' ? data.detail : 'Data unavailable'
          setResult({ url, error, receiverAlt: data?.receiver_alt_ft })
        } else setResult({ url, data, receiverAlt: data.receiver_alt_ft })
      } catch {
        if (!signal.aborted) setResult({ url, error: 'Request failed' })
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
