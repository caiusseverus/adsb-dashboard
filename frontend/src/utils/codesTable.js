// The codes table: what each code hears, which radars it has, and the state of its timing.
// A code has no place of its own; its radars have.

export const TIMING = {
  synced: { label: 'Synced', tone: 'good', title: 'The timing of the radar this code follows is in use' },
  holdover: { label: 'Holdover', tone: 'warn', title: 'Timing is coasting on the last good fit' },
  not_synced: { label: 'Not synced', tone: 'bad', title: 'There is a timing model but it is not usable now' },
  none: { label: 'None', tone: 'none', title: 'No timing model for this code' },
}

export function formatRate(perMin) {
  if (perMin == null) return '—'
  return perMin >= 100 ? `${Math.round(perMin)}` : perMin.toFixed(1)
}

export function describeRadars(code) {
  if (code.radars === 0 && code.tentative === 0) return 'None found'
  const found = `${code.radars} found`
  return code.tentative > 0 ? `${found} · ${code.tentative} tentative` : found
}

// Pins are checked against the fits: a pin within 5 km of its radar's fitted place agrees.
export function describePins(code) {
  if (code.radars === 0) return { text: '—', tone: 'none' }
  if (code.pinned === 0) return { text: 'No pins', tone: 'none' }
  const off = code.pinned - code.pin_checked
  const text = `${code.pin_checked} of ${code.radars} agree${off > 0 ? ` · ${off} off` : ''}`
  return { text, tone: off > 0 ? 'warn' : code.pin_checked === code.radars ? 'good' : 'none' }
}

export function timingFollows(code) {
  const radar = code.timing_follows
  if (!radar) return null
  return radar.number == null ? `${code.iid}` : `${code.iid}-${radar.number}`
}

// Each found radar's pulse spacing: radars on one code differ here.
export function describeSpacings(code) {
  const spacings = code.spacings || []
  if (spacings.length === 0) return '—'
  return spacings.map(s => `${s.number == null ? '' : `${s.number}: `}${s.spacing_ms.toFixed(2)}`).join(' · ') + ' ms'
}
