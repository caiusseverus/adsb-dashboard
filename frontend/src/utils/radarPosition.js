// The method that gives a radar's shown fitted place (radar.lat, radar.lon).
export const DEFAULT_METHOD = 'infoWeighted'

export const SERIES = [
  ['infoWeighted', 'Information-weighted · default', '#ff6b5e'],
  ['roll20', 'Rolling 20', '#f0883e'],
  ['roll100', 'Rolling 100', '#56bafa'],
  ['geomed', 'Cumulative geometric median', '#58d5a3'],
  ['kalman', 'Adaptive Kalman', '#cf9aff'],
  ['hourly', 'Hourly geometric medians', '#f4d35e'],
  ['qualityKalman', 'Quality Kalman', '#ff91b2'],
]

// Each method's centre for one radar. The shown place is live even between database saves, and
// a radar without enough recorded fits has only the median of its recent ones (rolling 20).
export function mapCentres(radar, rows) {
  const shown = radar.fitted_by === 'all_fits' ? DEFAULT_METHOD : 'roll20'
  return { ...rows?.get(radar.id)?.positions, [shown]: [radar.lat, radar.lon] }
}

// Where to draw a radar under one method; the shown place when that method has no estimate, so
// a missing one never moves a marker to a pin or makes the radar disappear.
export function methodPoint(radar, method, centres) {
  return centres[method] ?? [radar.lat, radar.lon]
}

// One quality measure of the fits, in up to `slots` equal stretches of time of at least an hour each:
// the median and the middle half (band) of the fits in each. A stretch without fits has neither, so
// that the line breaks there.
export function qualitySlots(points, measure, slots = 60) {
  const rated = (points ?? []).filter(point => Number.isFinite(point.quality?.[measure]))
  if (!rated.length) return []
  const start = rated[0].ts
  const width = Math.max(3600, (rated.at(-1).ts - start) / slots)
  const groups = []
  for (const point of rated) {
    const slot = Math.min(slots - 1, Math.floor((point.ts - start) / width));
    (groups[slot] ??= []).push(point.quality[measure])
  }
  return Array.from(groups, (values, slot) => {
    const row = { ts: start + (slot + 0.5) * width, fits: values?.length ?? 0, middle: null, band: null }
    if (!values) return row
    values.sort((a, b) => a - b)
    const at = share => {
      const place = share * (values.length - 1)
      const below = Math.floor(place)
      return values[below] + (place - below) * ((values[below + 1] ?? values[below]) - values[below])
    }
    return { ...row, middle: at(0.5), band: [at(0.25), at(0.75)] }
  })
}
