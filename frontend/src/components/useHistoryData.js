import { useEffect, useState } from 'react'

const DAY_MS = 86400000

// Use the request date for both the response and its UTC axis.
export function useHistoryData(url, distribution = false) {
  const [day, setDay] = useState(() => Math.floor(Date.now() / DAY_MS))
  const [refresh, setRefresh] = useState(0)
  const [result, setResult] = useState(null)
  const [attempt, setAttempt] = useState(0)

  useEffect(() => {
    const timer = setTimeout(() => setDay(Math.floor(Date.now() / DAY_MS)),
      (day + 1) * DAY_MS - Date.now())
    return () => clearTimeout(timer)
  }, [day])

  useEffect(() => {
    if (!url) return
    const controller = new AbortController()
    // Keep the previous view visible during a background refresh of the same URL.
    const timer = setTimeout(() => setRefresh(n => n + 1), 5 * 60 * 1000)
    const { signal } = controller
    fetch(url, { signal })
      .then(response => {
        if (!response.ok) throw new Error(`HTTP ${response.status}`)
        return response.json()
      })
      .then(data => {
        if (!Array.isArray(distribution ? data?.cells : data)) throw new Error('Invalid chart data')
        if (!signal.aborted) setResult({ url, day, attempt, data })
      })
      .catch(error => {
        if (!signal.aborted) setResult({ url, day, attempt, error: error.message })
      })
    return () => {
      clearTimeout(timer)
      controller.abort()
    }
  }, [url, day, attempt, distribution, refresh])

  const current = result?.url === url && result.day === day && result.attempt === attempt
  return {
    today: day * DAY_MS,
    data: current ? result.data : undefined,
    loading: Boolean(url) && !current,
    error: current ? result.error : null,
    retry: () => setAttempt(n => n + 1),
  }
}
