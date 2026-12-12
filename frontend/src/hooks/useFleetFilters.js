import { useEffect, useState } from 'react'

// Keep each Fleet control independent when navigating to Sightings and back.
export function useFleetFilters(name, initial) {
  const key = 'fleet.' + name
  const [value, setValue] = useState(() => {
    try {
      return JSON.parse(sessionStorage.getItem(key)) ?? initial
    } catch {
      return initial
    }
  })
  useEffect(() => {
    try { sessionStorage.setItem(key, JSON.stringify(value)) }
    catch { /* Private browsing can disable storage. */ }
  }, [key, value])
  return [value, setValue]
}
