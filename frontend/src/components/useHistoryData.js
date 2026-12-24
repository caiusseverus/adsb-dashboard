import { useEffect, useRef, useState } from 'react'
import { requestJson } from '../utils/serverError'
import { useResource } from '../utils/useResource'

const DAY_MS = 86400000

const reader = rowsOf => async (url, signal) => {
  const data = await requestJson(url, 'GET', undefined, signal)
  if (!Array.isArray(rowsOf(data))) throw new Error('the answer is not chart data')
  return data
}
const readRows = reader(data => data)
const readCells = reader(data => data?.cells)

// Use the request date for both the response and its UTC axis: a new day starts afresh.
// `view` is what the drawing needs to know of the choice behind the data (its bucket size, say).
// While another choice loads, the chart drawn last is given again with its own view, marked old,
// so that the page keeps its height and labels never sit on another choice's data. Without a view
// there is nothing to draw until the new data is there.
export function useHistoryData(url, distribution = false, view = null) {
  const last = useRef(null)
  const [day, setDay] = useState(() => Math.floor(Date.now() / DAY_MS))
  useEffect(() => {
    const timer = setTimeout(() => setDay(Math.floor(Date.now() / DAY_MS)),
      (day + 1) * DAY_MS - Date.now())
    return () => clearTimeout(timer)
  }, [day])
  const chart = useResource(url, { key: url + '|' + day, pollMs: 5 * 60 * 1000, load: distribution ? readCells : readRows })
  const fresh = { ...chart, today: day * DAY_MS, view, old: false }
  if (chart.data !== undefined) last.current = fresh
  return view != null && chart.loading && last.current ? { ...last.current, old: true } : fresh
}
