// The Wind page's choices and words, apart from the drawing.

/** Stronger wind is brighter: [from this many knots, colour]. */
export const SPEEDS = [[0, '#4a7fb5'], [20, '#6d9fd3'], [50, '#94bfec'], [80, '#bddafa'], [120, '#eaf4ff']]
export const speedColour = speed => SPEEDS.findLast(([least]) => speed >= least)[1]

export const speedLabel = i => i === SPEEDS.length - 1 ? `${SPEEDS[i][0]}+` : `${SPEEDS[i][0]}–${SPEEDS[i + 1][0]}`

export const bandLabel = (height, band) => `${height.toLocaleString('en-GB')}–${(height + band).toLocaleString('en-GB')} ft`

/** The heights that have a wind, highest first: { height, places, sure }. */
export function heights(cells) {
  const found = new Map()
  for (const { height, weak } of cells) {
    const entry = found.get(height) ?? { height, places: 0, sure: 0 }
    entry.places++
    if (!weak) entry.sure++
    found.set(height, entry)
  }
  return [...found.values()].sort((a, b) => b.height - a.height)
}

/** The chosen height while it has a wind, or else the one best covered. */
export function heightToShow(list, chosen) {
  if (list.some(entry => entry.height === chosen)) return chosen
  return list.reduce((best, entry) => !best || entry.sure > best.sure
    || (entry.sure === best.sure && entry.places > best.places) ? entry : best, null)?.height ?? null
}

/** The longitude on the side of the map where the receiver is drawn, for a receiver near 180°. */
export const besideReceiver = (lon, receiverLon = lon) => lon + 360 * Math.round((receiverLon - lon) / 360)

/** All heights at one place, highest first. */
export const column = (cells, lat, lon) =>
  cells.filter(cell => cell.lat === lat && cell.lon === lon).sort((a, b) => b.height - a.height)

export const windText = ({ from, speed }) =>
  speed === 0 ? 'calm' : `${String(from || 360).padStart(3, '0')}° ${speed} kt`

export const temperatureText = value => `${Math.round(value) < 0 ? '−' : ''}${Math.abs(Math.round(value))} °C`

/** The days on record, latest first, each with its half hours: { day: '2026-12-26', times }. */
export function days(times) {
  const found = new Map()
  for (const ts of times) {
    const day = new Date(ts * 1000).toISOString().slice(0, 10)
    if (!found.has(day)) found.set(day, [])
    found.get(day).push(ts)
  }
  return [...found].map(([day, list]) => ({ day, times: list })).reverse()
}

/** Why there is no wind to show, or null. `clock` writes a time. */
export function emptyReason({ beast, decoder, receiver, cells, status }, clock) {
  if (cells.length) return null
  if (!beast) return 'Wind needs the raw Beast connection. This dashboard reads its aircraft from readsb.'
  if (!decoder) return 'Wind needs the fast decoder, which is missing from this installation.'
  if (!receiver) return 'Wind needs the receiver’s location. Set it in Settings.'
  const { last, ready_ts: ready, aircraft_now: now } = status
  if (last && !last.aircraft && !now) {
    return 'No aircraft in level flight gave its heading and airspeed. They do so only when a radar asks, and in some countries none does.'
  }
  if (last?.aircraft && !last.learned) {
    return 'Still learning the compass correction. This needs aircraft flying in different directions at the same height.'
  }
  return `Collecting: ${now} aircraft so far.${ready ? ` The first winds should be ready soon after ${clock(ready)}.` : ''}`
}
