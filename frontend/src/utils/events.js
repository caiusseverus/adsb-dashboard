import { requestJson } from './serverError.js'
import { DAY, utcDay } from './trafficProfile.js'

export const isCandidate = event => ['pending', 'unconfirmed'].includes(event.status)
export const eventStatus = event => ({
  pending: 'Pending', active: 'Active', cleared: 'Cleared', lost: 'Signal lost',
  unconfirmed: 'Unconfirmed', legacy: 'Older record',
}[event.status] || event.status || 'Older record')

export const duration = event => event.ts_last == null ? null : Math.max(0, Math.round(event.ts_last - event.ts))
export const utcClock = ts => new Date(ts * 1000).toISOString().slice(11, 19)
export const timestamp = ts => ts == null ? '—' : utcDay(ts) + ' ' + utcClock(ts)

export function fmtDuration(seconds) {
  if (seconds == null) return '—'
  const hours = Math.floor(seconds / 3600)
  const minutes = Math.floor(seconds / 60) % 60
  if (hours) return hours + 'h ' + minutes + 'm'
  return (minutes ? minutes + 'm ' : '') + seconds % 60 + 's'
}

// Read to the end so counts, sorting, search and CSV all use the same population.
// Collapse repeated IDs if a new record moves the offset during a paged read.
export async function fetchEvents(url, signal) {
  const rows = new Map()
  const limit = 500
  for (let offset = 0; ; offset += limit) {
    const page = await requestJson(url + '&limit=' + limit + '&offset=' + offset, 'GET', undefined, signal)
    if (!Array.isArray(page)) throw new Error('Could not load all events')
    const before = rows.size
    for (const row of page) rows.set(row.id, row)
    if (page.length < limit) return [...rows.values()]
    if (before === rows.size) throw new Error('Could not load all events')
  }
}

const WHOLE_READ_MS = 3600_000

/**
 * A reader for useResource that fetches a period once, and after that only what was written since.
 * The whole period is read again each hour, to drop what the server has deleted or joined.
 * Gives back the same list when nothing has changed.
 */
export function eventReader(now = Date.now) {
  let kept = null
  return async (url, signal) => {
    const at = now()
    const fresh = kept?.url === url && at - kept.wholeAt < WHOLE_READ_MS
    const read = await fetchEvents(fresh ? url + '&since=' + kept.newest : url, signal)
    // Asking from the newest time on returns its rows again: leave out those already here.
    const changed = fresh ? read.filter(row => row.updated_ts !== kept.rows.get(row.id)?.updated_ts) : read
    if (fresh && !changed.length) return kept.list
    const rows = new Map(fresh ? kept.rows : [])
    for (const row of changed) rows.set(row.id, row)
    const newest = changed.reduce((latest, row) => Math.max(latest, row.updated_ts ?? 0), fresh ? kept.newest : 0)
    kept = { url, rows, list: [...rows.values()], newest, wholeAt: fresh ? kept.wholeAt : at }
    return kept.list
  }
}

export function selectEvents(rows, filter, query, sort, ascending) {
  const needle = query.toLowerCase().trim()
  const matched = rows.filter(event => {
    if (filter === 'unconfirmed') {
      if (!isCandidate(event)) return false
    } else {
      if (isCandidate(event)) return false
      if (filter === 'active' ? event.status !== 'active'
        : filter !== 'confirmed' && filter !== (event.squawk || (event.ra_corrective ? 'corrective' : 'preventive'))) return false
    }
    return !needle || [event.icao, event.callsign, event.registration, event.type_code, event.operator,
      event.country, event.threat_icao, event.threat_reg, event.threat_type_code, event.ra_description,
      event.squawk, event.source, eventStatus(event)].some(value => String(value ?? '').toLowerCase().includes(needle))
  })
  const value = row => sort === 'duration' ? duration(row) : row[sort]
  return matched.sort((a, b) => {
    const x = value(a), y = value(b)
    if (x == null || y == null) return Number(x == null) - Number(y == null)
    const diff = typeof x === 'string' ? x.localeCompare(y) : x - y
    return (ascending ? diff : -diff) || b.ts - a.ts || b.id - a.id
  })
}

export function eventCsv(rows) {
  const columns = [
    'id', 'ts', 'ts_last', 'status', 'icao', 'callsign', 'registration', 'type_code', 'operator',
    'country', 'altitude', 'source', 'observations',
    ...(rows[0]?.squawk ? ['squawk', 'previous_squawk', 'next_squawk', 'emergency']
      : ['ra_description', 'ra_corrective', 'sensitivity_level', 'mte', 'threat_icao', 'threat_reg',
        'threat_type_code', 'raw_threat_icao', 'ara_bits', 'rac_bits', 'stages']),
  ]
  const lines = rows.map(event => columns.map(key => {
    let value = event[key] ?? ''
    if (key === 'stages') value = JSON.stringify(event.stages ?? [])
    if ((key === 'ts' || key === 'ts_last') && event[key] != null) value = new Date(value * 1000).toISOString()
    if (typeof value === 'string' && /^\s*[=+@-]/.test(value)) value = "'" + value
    return '"' + String(value).replaceAll('"', '""') + '"'
  }).join(','))
  return [columns.join(','), ...lines].join('\r\n')
}

// UTC calendar buckets for multi-day periods, hourly for the last 24 hours.
// `most` is how many bars there is room for: about that many, of whole hours or days.
export function eventTimeline(squawks, acas, start, end, most = 31) {
  const unit = end - start <= DAY ? 3600 : DAY
  const step = unit * Math.ceil((end - start) / unit / most)
  const origin = Math.floor(start / step) * step
  const bins = Array.from({ length: Math.ceil((end - origin) / step) }, (_, i) => ({
    // The first bar's start moves on with the period; its key does not.
    key: origin + i * step, start: Math.max(start, origin + i * step), end: Math.min(end, origin + (i + 1) * step),
    squawks: 0, acas: 0,
  }))
  for (const [key, rows] of Object.entries({ squawks, acas })) {
    for (const row of rows) {
      if (!isCandidate(row) && row.ts >= start && row.ts < end) bins[Math.floor((row.ts - origin) / step)][key]++
    }
  }
  return bins
}

// Preserve explicit gaps and avoid interpolating between sparse fixes.
export function altitudeRuns(tracks) {
  const runs = []
  let run = []
  for (const sample of tracks) {
    if (!Number.isFinite(sample.altitude) || sample.ts - run.at(-1)?.ts > 90) run = []
    if (!Number.isFinite(sample.altitude)) continue
    if (!run.length) runs.push(run)
    run.push(sample)
  }
  return runs
}

// Keep both aircraft in the same Leaflet world copy and preserve raw CPA inputs.
export function replayPoints(tracks) {
  const origin = tracks.find(p => Number.isFinite(p.lat) && Number.isFinite(p.lon))
  if (!origin) return tracks
  return tracks.map(p => {
    if (!Number.isFinite(p.lon)) return p
    const turns = Math.round((origin.lon - p.lon) / 360)
    return turns ? { ...p, lon: p.lon + 360 * turns } : p
  })
}
