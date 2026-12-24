import { useLayoutEffect, useRef, useState } from 'react'

/** [ref, width]: how wide the element is, in whole CSS pixels; 0 until it has been measured. */
export function useWidth() {
  const ref = useRef(null)
  const [width, setWidth] = useState(0)
  useLayoutEffect(() => {
    const measure = () => setWidth(Math.floor(ref.current.clientWidth))
    const observer = new ResizeObserver(measure)
    observer.observe(ref.current)
    measure()
    return () => observer.disconnect()
  }, [])
  return [ref, width]
}
