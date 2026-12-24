import { EMERGENCY_SQUAWKS, EMERGENCY_STATES } from './squawks.js'
import { ACAS, EMERGENCY, GOOD, MLAT, MILITARY, WARN } from './theme.js'

/** What an aircraft reports as an emergency, by squawk or as a state, in words, or null. */
export function emergencyLabel(ac) {
  const reported = ac.emergency && ac.emergency !== 'none' ? ac.emergency : null
  return EMERGENCY_SQUAWKS[ac.squawk] || (reported && (EMERGENCY_STATES[reported] ?? reported))
}

export function isMlatPosition(ac) {
  return ac.pos_source ? ac.pos_source === 'mlat' : Boolean(ac.mlat)
}

/** The one category that colours an aircraft, most urgent first. Every page uses these. */
export const CATEGORIES = {
  emergency:   { label: 'Emergency',   color: EMERGENCY },
  acas:        { label: 'ACAS',        color: ACAS },
  military:    { label: 'Military',    color: MILITARY },
  mlat:        { label: 'MLAT',        color: MLAT },
  interesting: { label: 'Interesting', color: WARN },
  civil:       { label: 'Civil',       color: GOOD },
}

const ORDER = Object.keys(CATEGORIES)
/** The category of a record that holds these as plain flags. A recorded track can give `mlat` for one position. */
export function flaggedCategory(flags, mlat = flags.mlat) {
  for (const key of ORDER) if (key === 'mlat' ? mlat : flags[key]) return key
  return 'civil'
}

/** The category of a live aircraft. */
export function categoryOf(ac) {
  return flaggedCategory({ emergency: emergencyLabel(ac), acas: ac.acas_ra_active, military: ac.military,
    mlat: isMlatPosition(ac), interesting: ac.interesting })
}
