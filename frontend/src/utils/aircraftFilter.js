import { EMERGENCY_SQUAWKS } from './squawks.js'

export const AIRCRAFT_FILTERS = ['all', 'military', 'mlat', 'interesting', 'emergency', 'acas']

export function aircraftPassesFilter(ac, filter) {
  if (filter === 'military')    return !!ac.military
  if (filter === 'mlat')        return !!ac.mlat
  if (filter === 'interesting') return !!ac.interesting
  if (filter === 'emergency')   return !!(ac.squawk && EMERGENCY_SQUAWKS[ac.squawk])
  if (filter === 'acas')        return !!ac.acas_ra_active
  return true
}
