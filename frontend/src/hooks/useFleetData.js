import { createContext, useContext } from 'react'
import { useResource } from '../utils/useResource'

// Counts the presses of the page's Refresh button; every read below it follows.
export const FleetRefresh = createContext(0)

export function useFleetData(endpoint, since, options = {}, delayMs = 0) {
  const refresh = useContext(FleetRefresh)
  const params = new URLSearchParams(options)
  if (since) params.set('since', since)
  return useResource('/api/fleet/' + endpoint + '?' + params, { refresh, delayMs })
}
