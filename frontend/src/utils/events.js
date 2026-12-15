import { DAY, utcDay } from './trafficProfile.js'

export const isCandidate = event => ['pending', 'unconfirmed'].includes(event.status)
export const eventStatus = event => ({
  pending: 'Pending', active: 'Active', cleared: 'Cleared', lost: 'Signal lost',
  unconfirmed: 'Unconfirmed', legacy: 'Legacy',
}[event.status] || event.status || 'Legacy')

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
    const response = await fetch(url + '&limit=' + limit + '&offset=' + offset, { signal })
    if (!response.ok) throw new Error('HTTP ' + response.status)
    const page = await response.json()
    if (!Array.isArray(page)) throw new Error('Invalid event list')
    const before = rows.size
    for (const row of page) rows.set(row.id, row)
    if (page.length < limit) return [...rows.values()]
    if (before === rows.size) throw new Error('The server repeated a page')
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
export function eventTimeline(squawks, acas, start, end) {
  const step = end - start <= DAY ? 3600 : DAY * Math.ceil((end - start) / DAY / 31)
  const origin = Math.floor(start / step) * step
  const bins = Array.from({ length: Math.ceil((end - origin) / step) }, (_, i) => ({
    start: Math.max(start, origin + i * step), end: Math.min(end, origin + (i + 1) * step),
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
