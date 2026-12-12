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
