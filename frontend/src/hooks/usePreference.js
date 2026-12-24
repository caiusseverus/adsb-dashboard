import { useCallback, useEffect, useRef, useState } from 'react'

const sameType = (value, initial) => typeof value === typeof initial && value !== null

/**
 * useState for how things are drawn, kept in this browser. What is being looked at goes in the
 * address instead: see useUrlState. A saved value that `valid` refuses is not used.
 */
export function usePreference(key, initial, valid = sameType) {
  const [value, setValue] = useState(() => {
    try {
      const saved = JSON.parse(localStorage.getItem(key))
      return valid(saved, initial) ? saved : initial
    } catch { return initial }
  })
  const saved = useRef(value)
  useEffect(() => {
    if (saved.current === value) return
    saved.current = value
    try { localStorage.setItem(key, JSON.stringify(value)) } catch { /* Storage may be disabled. */ }
  }, [key, value])
  return [value, setValue]
}

/** Several preferences saved under one key. Each part is checked where it is used. */
export function usePreferences(key) {
  const [saved, setSaved] = usePreference(key, {})
  const update = useCallback(changes => setSaved(old => ({ ...old, ...changes })), [setSaved])
  return [saved, update]
}
