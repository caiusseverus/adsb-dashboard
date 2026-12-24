import { useEffect, useRef, useState } from 'react'
import { rowsInView } from '../utils/rowsInView'

/** For a long table that scrolls inside a box: which rows to draw, and the height to leave for the rest.
 *
 * Put wrapRef on the box and bodyRef on the tbody. Its last row must be the empty one of height `rest`.
 */
export function useRowsInView(total, layout) {
  const wrapRef = useRef(null)
  const bodyRef = useRef(null)
  const [view, setView] = useState({ count: rowsInView(), rowHeight: 0 })
  const drawn = Math.min(total, view.count)
  const drawnRef = useRef(drawn)
  drawnRef.current = drawn

  useEffect(() => {
    const wrap = wrapRef.current
    function measure() {
      const rows = bodyRef.current?.rows
      if (!rows) return
      const last = rows[drawnRef.current - 1]
      if (!last) return
      const rowHeight = (last.getBoundingClientRect().bottom - rows[0].getBoundingClientRect().top) / drawnRef.current
      const count = rowsInView(wrap.scrollTop, wrap.clientHeight, rowHeight)
      setView(old => (old.count === count && Math.abs(old.rowHeight - rowHeight) < 0.5 ? old : { count, rowHeight }))
    }
    const resize = new ResizeObserver(measure)
    resize.observe(wrap)
    wrap.addEventListener('scroll', measure, { passive: true })
    return () => {
      resize.disconnect()
      wrap.removeEventListener('scroll', measure)
    }
  }, [layout])

  return { wrapRef, bodyRef, drawn, rest: (total - drawn) * view.rowHeight }
}
