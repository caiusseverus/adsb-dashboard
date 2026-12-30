// Wording and geometry of the Localise page.
import { KM_PER_NM, formatKm, kmToNm } from './format.js'

export const GRADES = {
  good: { label: 'Good' }, rough: { label: 'Rough' }, direction: { label: 'No position' }, none: { label: 'No position' },
}

const REASONS = {
  no_measurement: 'No radar replies',
  unmatched: 'Replies heard, none usable yet',
  not_answering: 'Not answering any radar now',
  waiting_turn: 'Waiting for its turn',
  adsb_lost: 'Sends ADS-B, no position now',
  adsb_unconfirmed: 'ADS-B position not confirmed yet',
  one_radar: 'Only one radar',
  no_crossing: 'Radar bearings do not cross',
  too_few_turns: 'Needs another radar sweep',
  measurements_disagree: 'Radars disagree',
  two_places_fit: 'Two possible positions',
  too_uncertain: 'Too uncertain (over 8 nm)',
  out_of_range: 'Result out of receiver range',
  off_track: 'Does not match its track',
  too_fast: 'Speed not possible',
  unbounded: 'Too uncertain',
  no_convergence: 'No position found',
}

const WHY = {
  never_positioned: 'No position sent',
  fresh_adsb: 'ADS-B position not confirmed yet',
  incomplete_adsb: 'Sends ADS-B, no complete position now',
  stale_adsb: 'Last position too old',
  mlat: 'No ADS-B position; MLAT available',
  intermittent_mlat: 'No ADS-B position; MLAT lost',
  check: 'Accuracy check',
}

const UNAVAILABLE = {
  off: 'Aircraft location is off. Turn it on in Settings.',
  starting: 'Aircraft location is starting.',
  failed: 'Aircraft location could not start. The server log says why.',
  no_receiver_position: 'Set your receiver location to locate aircraft.',
  no_radar_worker: 'Radar processing is not running. See Status.',
}

export const describeReason = reason => REASONS[reason] ?? reason
// Why a row has no position. Replies were heard, too new yet or not told to be a located radar's: that is not silence.
export const describeUnplaced = row => describeReason(row.reason === 'no_measurement' && row.bursts ? 'unmatched' : row.reason)
// The second line of such a row.
export const describeWait = row => row.reason === 'adsb_lost' ? 'Located only while selected or watched'
  : row.reason === 'adsb_unconfirmed' ? 'Not located while it sends ADS-B' : describeWhy(row.why)
export const describeWhy = why => WHY[why] ?? why

export const describeUnavailable = reason => UNAVAILABLE[reason] ?? 'Aircraft location is not available.'

export function describeState(status) {
  if (!status) return null
  if (status.state === 'unavailable') return describeUnavailable(status.reason)
  if (status.state === 'waiting') return 'Waiting for radars to be located. How long this takes depends on traffic: busy areas are quicker.'
  return null
}

export function formatError(km) {
  if (km == null) return '—'
  if (km < 0.1) return 'under 100 m'
  return km < 0.95 ? `${Math.round(km * 10) * 100} m` : `${kmToNm(km).toFixed(1)} nm`
}

// The estimated error in words. About nine in ten places are within it.
export const describeWithin = km => `within about ${formatError(Math.max(km, 0.1))}`

// A measured error bears a finer figure than an expected one.
export function formatKnown(km) {
  if (km == null) return '—'
  if (km < 0.01) return 'under 10 m'
  return km < 0.995 ? `${Math.round(km * 100) * 10} m` : `${kmToNm(km).toFixed(1)} nm`
}

export function formatAge(seconds) {
  if (seconds == null) return '—'
  return seconds < 90 ? `${Math.round(seconds)} s` : `${Math.round(seconds / 60)} min`
}

export const BASES = { measured: 'Measured', followed: 'Measured with track', carried: 'Projected', clusters: 'Reply timing', combined: 'Combined' }

// Seconds since the aircraft was last measured. A place carried on is newer than the measurement it started from.
export const measuredAge = (place, now) => Math.max(0, now - place.ts + (place.basis === 'carried' ? place.carried_s : 0))

export function describeMeasured(place, now) {
  const age = formatAge(measuredAge(place, now))
  return place.basis === 'carried' ? `Projected for ${age}` : `${age} ago`
}

// The altitude the aircraft last reported, with its age once it is too old to locate it by.
export function describeAltitude(row, now) {
  if (row.altitude_ft != null) return { text: `${row.altitude_ft.toLocaleString()} ft`, age: null }
  const last = row.reported_altitude
  return last ? { text: `${last.ft.toLocaleString()} ft`, age: `${formatAge(Math.max(0, now - last.ts))} ago` } : null
}

// What the place of a row rests on.
export function describeSources(row) {
  if (row.place?.basis === 'carried') return 'from its last course'
  if (row.place?.basis === 'clusters') return `reply timing, ${row.bearing_radars} radars`
  const parts = []
  if (row.range_radars) parts.push(`range from ${row.range_radars}`)
  // Those known only by when the aircraft answers are among the bearings.
  const measured = row.bearing_radars - (row.reply_radars ?? 0)
  if (measured) parts.push(`bearing from ${measured}`)
  if (row.reply_radars) parts.push(`reply timing from ${row.reply_radars}`)
  if (row.place?.basis === 'followed' || row.tracked) parts.push('previous track')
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
    label: 'Median error', of: figures => figures.compared >= MIN_CHECKS ? -figures.median_km : null,
    steps: [[-Infinity, 'over 2 nm'], [-2 * KM_PER_NM, '0.5 to 2 nm'], [-0.5 * KM_PER_NM, '300 m to 0.5 nm'], [-0.3, '100 to 300 m'], [-0.1, 'under 100 m']],
  },
  placed: {
    label: 'Share located', of: figures => figures.tried >= MIN_CHECKS ? shareOf(figures) : null,
    steps: [[0, 'under 25%'], [0.25, '25 to 50%'], [0.5, '50 to 75%'], [0.75, '75 to 90%'], [0.9, 'over 90%']],
  },
}

export const shareOf = figures => figures.tried ? figures.placed / figures.tried : null
// Only none is 0% and only all is 100%.
export function formatShare(share) {
  if (share == null) return '—'
  if (share > 0 && share < 0.01) return '<1%'
  return share > 0.99 && share < 1 ? '>99%' : `${Math.round(share * 100)}%`
}

// The colour of a square, or null when it has too few checks for one.
export function stepColor(measure, figures) {
  const value = MEASURES[measure].of(figures)
  return value == null ? null : STEPS[MEASURES[measure].steps.findLastIndex(([from]) => value >= from)]
}

export const legend = measure => MEASURES[measure].steps.map(([, label], i) => ({ label, color: STEPS[i] })).reverse()

// One line on a square, or on everything.
export function describeFigures(figures) {
  const parts = [`${figures.placed.toLocaleString()} of ${figures.tried.toLocaleString()} located`]
  if (figures.compared) {
    if (figures.compared !== figures.placed) parts.push(`${figures.compared.toLocaleString()} compared`)
    parts.push(`median error ${formatKnown(figures.median_km)}`, `90% within ${formatKnown(figures.p90_km)}`)
    if (figures.within_expected != null) parts.push(`${formatShare(figures.within_expected / figures.compared)} within their estimated error`)
  }
  return parts.join(', ')
}

export const nameOf = row => row.callsign || row.icao

// Those just measured first, the good before the rough, then those only carried on, then the rest. By name within
// each, so that a row stays where it is while the figures change.
export function sortAircraft(rows) {
  const rank = row => isPlaced(row) ? (row.place.basis === 'carried' ? 2 : RANK[row.grade]) : isSender(row) ? 5 : isIdle(row) ? 4 : 3
  return [...rows].sort((a, b) => rank(a) - rank(b)
    || nameOf(a).localeCompare(nameOf(b), 'en', { numeric: true }) || a.icao.localeCompare(b.icao))
}

export const isPlaced = row => row.grade in RANK
// It sends ADS-B, so it is placed only when chosen.
export const isSender = row => row.reason === 'adsb_lost' || row.reason === 'adsb_unconfirmed'
// It would be placed if radars were heard questioning it.
export const isIdle = row => row.reason === 'not_answering'

// Those only carried on count apart: nothing has measured them lately.
export function countGrades(rows) {
  const placed = rows.filter(isPlaced)
  const projected = placed.filter(row => row.place.basis === 'carried').length
  return { located: placed.length - projected, projected, unplaced: rows.length - placed.length }
}

const SIDES = ['right', 'left', 'top', 'bottom']

// The side of its marker each label goes on so that none covers another, or null where there is no room.
// marks: { x, y, width } in pixels, the most important first. size: { x, y } of the map, if labels should stay on it where they can.
export function labelSides(marks, size = null, height = 20, gap = 12) {
  const taken = marks.map(({ x, y }) => [x - 7, y - 7, x + 7, y + 7])
  return marks.map(({ x, y, width }, i) => {
    const boxes = {
      right: [x + gap, y - height / 2, x + gap + width, y + height / 2],
      left: [x - gap - width, y - height / 2, x - gap, y + height / 2],
      top: [x - width / 2, y - gap - height, x + width / 2, y - gap],
      bottom: [x - width / 2, y + gap, x + width / 2, y + gap + height],
    }
    const free = SIDES.filter(name => {
      const [west, north, east, south] = boxes[name]
      return taken.every(([w, n, e, s], j) => j === i || east <= w || west >= e || south <= n || north >= s)
    })
    const side = free.find(name => {
      const [west, north, east, south] = boxes[name]
      return !size || west >= 0 && north >= 0 && east <= size.x && south <= size.y
    }) ?? free[0]
    if (side) taken.push(boxes[side])
    return side ?? null
  })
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
  if (item.miss == null) return unit === 'deg' ? `${Math.round((item.value + 360) % 360)}°` : `${Math.round(kmToNm(item.value))} nm`
  const size = Math.abs(item.miss)
  return unit === 'deg' ? `${size.toFixed(1)}° off` : `${formatKm(size)} off`
}
