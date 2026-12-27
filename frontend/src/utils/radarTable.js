import { describePin, describeSync, fromReceiver, radarLabel, radarPeriod } from './radarList.js'
import { SYNC_STATES, syncState } from './radarTiming.js'

// The rows of the radar list: which are shown, in what order.

export const COLUMNS = [
  ['radar', 'Radar'], ['distance', 'Distance'], ['sync', 'Sync'], ['rotation', 'Rotation'],
  ['located', 'Last located'], ['pin', 'Pin error'],
]
// As kept in the address: a column, with a minus for the other way round.
export const SORTS = COLUMNS.flatMap(([key]) => [key, `-${key}`])

const SYNC_ORDER = Object.keys(SYNC_STATES)
const VALUE = {
  radar: () => 0, // the order of codes and numbers, which also settles ties
  distance: row => row.from?.km,
  sync: row => SYNC_ORDER.indexOf(syncState(row.radar.sync).key),
  rotation: row => radarPeriod(row.radar).seconds,
  located: row => -row.radar.last_seen,
  // by the better place, where there are two
  pin: ({ radar: { pin, pulse } }) => pin && (pulse ?? pin).distance_km,
}

export function radarRow(radar, receiver) {
  const place = radar.place ?? radar
  return {
    radar, label: radarLabel(radar), name: radar.pin?.note || null,
    from: fromReceiver(receiver, place.lat, place.lon), sync: describeSync(radar), pin: describePin(radar),
  }
}

// Every word typed must be in the label or the name.
export function matches(row, text) {
  const words = text.toLowerCase().split(/\s+/).filter(Boolean)
  const said = `${row.label} ${row.name ?? ''}`.toLowerCase()
  return words.every(word => said.includes(word))
}

const byLabel = (a, b) => a.radar.iid - b.radar.iid
  || (a.radar.number ?? Infinity) - (b.radar.number ?? Infinity) || (a.radar.id ?? 0) - (b.radar.id ?? 0)

// Rows without a value, such as a radar without a pin, come last either way.
export function sortRows(rows, sort) {
  const down = sort.startsWith('-')
  const value = VALUE[down ? sort.slice(1) : sort]
  const sign = down ? -1 : 1
  return [...rows].sort((a, b) => {
    const [x, y] = [value(a), value(b)]
    if (x == null || y == null) return (x == null) - (y == null) || byLabel(a, b)
    return sign * (x - y) || (value === VALUE.radar ? sign : 1) * byLabel(a, b)
  })
}

/**
 * The radars to list: those of one code or all, that match the text, without the possible ones unless
 * asked for or a code was chosen. The open radar is always listed.
 */
export function listedRadars(rows, { iid = null, text = '', possible = false, openId = null, sort = 'distance' }) {
  return sortRows(rows.filter(row => row.radar.id === openId && openId != null
    || (iid == null ? row.radar.confirmed || possible : row.radar.iid === iid) && matches(row, text)), sort)
}
