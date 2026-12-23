// Wording and geometry of the Localise page.

export const GRADES = {
  good: { label: 'Good', meaning: 'Range from two or more radars, and an expected error under 2 km' },
  rough: { label: 'Rough', meaning: 'A place with an expected error under 15 km' },
  direction: { label: 'No place', meaning: 'Radar replies were heard but do not settle on one place' },
  none: { label: 'No place', meaning: 'No radar with a known beam has turned past it lately' },
}

const REASONS = {
  no_measurement: 'No reply matched to a radar',
  one_radar: 'Direction from one radar only',
  no_crossing: 'Bearings do not cross',
  too_few_turns: 'Only one radar pass so far',
  measurements_disagree: 'Radars disagree',
  two_places_fit: 'Two places fit',
  too_uncertain: 'Error over 15 km',
  out_of_range: 'Worked out too far away to be heard',
  off_track: 'Does not fit its earlier track',
  unbounded: 'Error cannot be judged',
  no_convergence: 'No answer found',
}

const WHY = {
  never_positioned: 'Has sent no position',
  stale_adsb: 'Stopped sending its position over 5 minutes ago',
  mlat: 'Sends no position; MLAT has one',
  intermittent_mlat: 'Sends no position; MLAT lost it',
  check: 'A check: it sends its position, but was placed without it',
}

const UNAVAILABLE = {
  off: 'Aircraft location is off. Turn it on in Settings.',
  starting: 'Aircraft location is starting.',
  failed: 'Aircraft location could not start. The server log says why.',
  no_receiver_position: 'Set your receiver location to locate aircraft.',
  no_radar_worker: 'Aircraft location needs the radar worker, which is not running.',
}

export const describeReason = reason => REASONS[reason] ?? reason
export const describeWhy = why => WHY[why] ?? why

export const describeUnavailable = reason => UNAVAILABLE[reason] ?? 'Aircraft location is not available.'

export function describeState(status) {
  if (!status) return null
  if (status.state === 'unavailable') return describeUnavailable(status.reason)
  if (status.state === 'waiting') return 'Waiting for the radar worker to say where each radar is pointing.'
  return null
}

export function formatError(km) {
  if (km == null) return '—'
  if (km < 0.1) return 'under 100 m'
  return km < 0.95 ? `${Math.round(km * 10) * 100} m` : `${km.toFixed(1)} km`
}

// A measured error bears a finer figure than an expected one.
export function formatKnown(km) {
  if (km == null) return '—'
  if (km < 0.01) return 'under 10 m'
  return km < 0.995 ? `${Math.round(km * 100) * 10} m` : `${km.toFixed(1)} km`
}

export function formatAge(seconds) {
  if (seconds == null) return '—'
  return seconds < 90 ? `${Math.round(seconds)} s` : `${Math.round(seconds / 60)} min`
}

export const BASES = { measured: 'Measured', followed: 'Followed, with its earlier track', carried: 'Carried on, nothing new' }

// What the place of a row rests on.
export function describeSources(row) {
  if (row.place?.basis === 'carried') return `carried on for ${formatAge(row.place.carried_s)}, nothing new`
  const parts = []
  if (row.range_radars) parts.push(`range from ${row.range_radars}`)
  if (row.bearing_radars) parts.push(`bearing from ${row.bearing_radars}`)
  if (row.place?.basis === 'followed') parts.push('its earlier track')
  return parts.length ? parts.join(', ') : '—'
}

// A trail in pieces, those carried on apart from the rest. Each starts where the one before ends.
export function splitTrail(trail) {
  const pieces = []
  trail.forEach((point, i) => {
    const carried = point.basis === 'carried'
    if (i && pieces.at(-1)?.carried === carried) pieces.at(-1).points.push(point)
    else if (i) pieces.push({ carried, points: [trail[i - 1], point] })
  })
  return pieces
}

const SOURCES = { adsb: 'ADS-B', mlat: 'MLAT' }
export const describeSource = known => SOURCES[known.source] ?? known.source

const COMPARED_WITHIN_S = 30

// The newest place of the aircraft that could be compared with a position from ADS-B or MLAT, as a trail
// point with known set. Null if that is not about the place shown: MLAT may have lost it since.
export function lastCompared(row) {
  const point = row.trail.findLast(p => p.known)
  return point && row.place.ts - point.ts <= COMPARED_WITHIN_S ? point : null
}

const RANK = { good: 0, rough: 1 }

// Steps of the accuracy map, one hue, brighter for better. Checked against the dark map for lightness and contrast.
const STEPS = ['#1a5aad', '#2f7fdc', '#5fa4ef', '#93c2f5', '#d3e6fc']
export const MIN_CHECKS = 10 // fewer say too little to be coloured

export const MEASURES = {
  error: {
    label: 'Typical error', of: figures => figures.compared >= MIN_CHECKS ? -figures.median_km : null,
    steps: [[-Infinity, 'over 3 km'], [-3, '1 to 3 km'], [-1, '300 m to 1 km'], [-0.3, '100 to 300 m'], [-0.1, 'under 100 m']],
  },
  placed: {
    label: 'Share placed', of: figures => figures.tried >= MIN_CHECKS ? shareOf(figures) : null,
    steps: [[0, 'under 25 %'], [0.25, '25 to 50 %'], [0.5, '50 to 75 %'], [0.75, '75 to 90 %'], [0.9, 'over 90 %']],
  },
}

export const shareOf = figures => figures.tried ? figures.placed / figures.tried : null
export const formatShare = share => share == null ? '—' : `${Math.round(share * 100)} %`

// The colour of a square, or null when it has too few checks for one.
export function stepColor(measure, figures) {
  const value = MEASURES[measure].of(figures)
  return value == null ? null : STEPS[MEASURES[measure].steps.findLastIndex(([from]) => value >= from)]
}

export const legend = measure => MEASURES[measure].steps.map(([, label], i) => ({ label, color: STEPS[i] })).reverse()

// One line on a square, or on everything.
export function describeFigures(figures) {
  const parts = [`${figures.placed} of ${figures.tried} checks placed`]
  if (figures.compared) {
    parts.push(`typical error ${formatKnown(figures.median_km)}`, `${formatKnown(figures.p90_km)} at 90 %`)
  }
  return parts.join(', ')
}

// Placed aircraft first, best first; then those being tried, most heard first.
export function sortAircraft(rows) {
  const rank = row => RANK[row.grade] ?? 2
  return [...rows].sort((a, b) => rank(a) - rank(b)
    || (rank(a) < 2 ? a.place.error_km - b.place.error_km : b.bursts - a.bursts)
    || a.icao.localeCompare(b.icao))
}

export function countGrades(rows) {
  const placed = rows.filter(row => row.grade in RANK).length
  return { placed, carried: rows.filter(row => row.grade in RANK && row.place.basis === 'carried').length, good: rows.filter(row => row.grade === 'good').length, trying: rows.length - placed }
}

// The expected-error ellipse as a closed line. major_deg is clockwise from north.
export function errorEllipse(place, points = 48) {
  const turn = place.major_deg * Math.PI / 180
  const perLon = 111.195 * Math.cos(place.lat * Math.PI / 180)
  return Array.from({ length: points + 1 }, (_, i) => {
    const t = 2 * Math.PI * i / points
    const along = place.error_km * Math.cos(t)
    const across = place.minor_km * Math.sin(t)
    const north = along * Math.cos(turn) - across * Math.sin(turn)
    const east = along * Math.sin(turn) + across * Math.cos(turn)
    return [place.lat + north / 111.195, place.lon + east / perLon]
  })
}

export function headingDeg(place) {
  return (Math.atan2(place.east_m_s, place.north_m_s) * 180 / Math.PI + 360) % 360
}

export function speedKt(place) {
  return Math.hypot(place.east_m_s, place.north_m_s) * 1.943844
}

// One row per radar: its latest bearing and range, and how far each missed the place.
export function radarEvidence(detail, name) {
  const rows = new Map(detail.radars.map(radar => [radar.id, { radar, name: name(radar), passes: 0 }]))
  for (const item of detail.evidence) {
    const row = rows.get(item.radar_id)
    if (!row) continue
    row[item.kind] = item // oldest first, so the latest stays
    if (item.kind === 'bearing') row.passes += 1
  }
  return [...rows.values()].sort((a, b) => Boolean(b.path) - Boolean(a.path) || b.passes - a.passes
    || a.name.localeCompare(b.name))
}

export function describeMiss(item, unit) {
  if (!item) return '—'
  if (item.miss == null) return unit === 'deg' ? `${Math.round((item.value + 360) % 360)}°` : `${Math.round(item.value)} km`
  const size = Math.abs(item.miss)
  return unit === 'deg' ? `${size.toFixed(1)}° off` : size < 1 ? `${Math.round(size * 1000)} m off` : `${size.toFixed(1)} km off`
}
