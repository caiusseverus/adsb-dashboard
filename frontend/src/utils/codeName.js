// Interrogator codes as other Mode S software names them. The page receives the raw DF11 value
// (0–79): 0–15 are Interrogator Identifiers (II-0 to II-15; II-0 means no identifiable
// interrogator), 17–79 are Surveillance Identifiers (SI-1 to SI-63), and 16 would be SI-0, which
// is unused.
export function codeName(iid) {
  if (iid == null) return '—'
  if (iid >= 0 && iid <= 15) return `II-${iid}`
  if (iid === 16) return 'Unused'
  if (iid >= 17 && iid <= 79) return `SI-${iid - 16}`
  return `${iid}`
}

// The full meaning, with the raw value, for tooltips.
export function codeTitle(iid) {
  if (iid == null) return undefined
  if (iid === 0) return 'II-0: no identifiable interrogator (raw DF11 value 0)'
  if (iid >= 1 && iid <= 15) return `Interrogator Identifier ${iid} (raw DF11 value ${iid})`
  if (iid === 16) return 'Raw DF11 value 16, which would be SI-0: unused'
  if (iid >= 17 && iid <= 79) return `Surveillance Identifier ${iid - 16} (raw DF11 value ${iid})`
  return `Raw DF11 value ${iid}`
}
