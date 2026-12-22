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
