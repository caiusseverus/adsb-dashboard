// One radar's detail: where its fits fall around its pin, and how they changed over time.

const COMPASS = ['N', 'NE', 'E', 'SE', 'S', 'SW', 'W', 'NW']

export function median(values) {
  if (values.length === 0) return null
  const sorted = [...values].sort((a, b) => a - b)
  const middle = Math.floor(sorted.length / 2)
  return sorted.length % 2 ? sorted[middle] : (sorted[middle - 1] + sorted[middle]) / 2
}

// "1.2 km NE of the pin", from an offset in km east and north.
export function describeOffset({ east_km: east, north_km: north }, relativeTo) {
  const km = Math.hypot(east, north)
  const what = relativeTo === 'pin' ? 'the pin' : 'the fitted place'
  if (km < 0.05) return `on ${what}`
  const bearing = (Math.atan2(east, north) * 180 / Math.PI + 360) % 360
  const distance = km < 1 ? `${Math.round(km * 1000)} m` : `${km.toFixed(1)} km`
  return `${distance} ${COMPASS[Math.round(bearing / 45) % 8]} of ${what}`
}

// Half-width of a square plot that holds every fit, the place and (if there is one) the pin's 5 km circle.
export function scatterExtentKm(detail, agreeKm = 5) {
  const reach = [
    ...detail.recent.flatMap(fit => [Math.abs(fit.east_km), Math.abs(fit.north_km)]),
    Math.abs(detail.place_offset.east_km), Math.abs(detail.place_offset.north_km),
  ]
  const needed = Math.max(0.5, ...reach) * 1.15
  return detail.pin && needed > agreeKm * 0.6 ? Math.max(needed, agreeKm * 1.1) : needed
}

// Each fit's period as parts per million from the median of the recent fits: how steady the rotation is.
export function periodPpm(recent) {
  const middle = median(recent.map(fit => fit.period_s))
  return recent.map(fit => ({ ts: fit.ts, value: (fit.period_s / middle - 1) * 1e6 }))
}

// Round axis ticks from 0 (or a negative minimum) to at least max.
export function niceTicks(min, max, count = 4) {
  const span = Math.max(max - min, 1e-9)
  const raw = span / count
  const power = 10 ** Math.floor(Math.log10(raw))
  const step = [1, 2, 5, 10].map(m => m * power).find(s => s >= raw)
  const first = Math.floor(min / step) * step
  const ticks = []
  for (let value = first; value < max + step * 0.999; value += step) ticks.push(Number(value.toPrecision(12)))
  return ticks
}

// --- Fingerprint: what a radar's replies look like, from the worker's latest period search.

const MULTIPLE_TOLERANCE = 0.02 // a gap within 2 % of a whole number of spacings is a missed reply, not a stagger
const STAGGER_MIN_SHARE = 0.05

export function describeSpacing(fp) {
  if (!fp) return null
  return `${fp.spacing_ms.toFixed(2)} ms between interrogations, about ${Math.round(1000 / fp.spacing_ms)} a second`
}

// Peaks that are not whole multiples of the spacing mean the radar staggers its pulses.
export function staggerPeaks(fp) {
  if (!fp) return []
  return fp.peaks.filter(peak => {
    const ratio = peak.ms / fp.spacing_ms
    return peak.share >= STAGGER_MIN_SHARE && Math.abs(ratio - Math.round(ratio)) > MULTIPLE_TOLERANCE * Math.max(1, Math.round(ratio))
  })
}

export function describePeaks(fp) {
  if (!fp || fp.peaks.length === 0) return null
  return fp.peaks.map(peak => `${peak.ms.toFixed(2)} ms ${Math.round(peak.share * 100)} %`).join(' · ')
}

// The span over which aircraft answer, not the antenna's half-power width: replies
// from outside that width widen it, missed first or last replies narrow it.
export const FEW_LONG_BURSTS = 30

export function describeBeam(fp) {
  if (!fp || fp.beam_deg == null) return null
  const count = fp.long_bursts == null ? '' : ` from ${fp.long_bursts} bursts`
  return `observed beam span ${fp.beam_deg.toFixed(1)}° (p90 burst ${fp.burst_ms.toFixed(1)} ms${count})`
}

export function beamIsUncertain(fp) {
  return fp?.long_bursts != null && fp.long_bursts < FEW_LONG_BURSTS
}

// How the fitted place compares with the operator's pin, which is ground truth.
export function describePinCheck(pin) {
  if (pin.fits_elsewhere) {
    return {
      text: ', but good fits agree with each other away from it: the pin may be on a neighbouring head, or this may be another radar',
      tone: 'warn',
    }
  }
  return pin.agrees ? { text: ', agrees', tone: 'good' } : { text: ', more than 5 km off', tone: 'warn' }
}

// One fit's evidence, for its tooltip; older fits have none.
export function describeEvidence(fit) {
  const parts = []
  if (fit.loss_s != null) parts.push(`residual ${(fit.loss_s * 1000).toFixed(1)} ms`)
  if (fit.halves_km != null) parts.push(`halves ${formatKmShort(fit.halves_km)} apart`)
  return parts.join(' · ')
}

function formatKmShort(km) {
  return km < 1 ? `${Math.round(km * 1000)} m` : `${km.toFixed(1)} km`
}
