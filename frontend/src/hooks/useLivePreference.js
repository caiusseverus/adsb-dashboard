import { useState } from 'react'

export function useLivePreference(name) {
  const key = 'live.' + name
  const [enabled, setEnabled] = useState(() => {
    try { return localStorage.getItem(key) === 'true' }
    catch { return false }
  })

  function toggle() {
    setEnabled(!enabled)
    try { localStorage.setItem(key, String(!enabled)) }
    catch { /* Keep the current session usable when storage is blocked. */ }
  }

  return [enabled, toggle]
}
