export const DEFAULT_SIGHTINGS = {
  flag: 'all', days: 1, type_code: '', search: '', sort_col: 'last_seen', sort_dir: 'desc',
}

export const FLEET_FILTERS = {
  operator: 'Operator', country: 'Country', type_category: 'Category',
  military: 'Traffic', year: 'Year', origin: 'Origin', dest: 'Destination',
}

export function sightingsQuery(filters) {
  const params = new URLSearchParams()
  for (const key of [...Object.keys(DEFAULT_SIGHTINGS), ...Object.keys(FLEET_FILTERS)]) {
    const value = filters[key]
    if (value != null && String(value).trim()) params.set(key, String(value).trim())
  }
  return params.toString()
}

export function sightingBadges(ac) {
  const flags = []
  if (ac.military) {
    // Without a country for the aircraft or for home, plain Military says all that is known.
    const label = { foreign: 'Foreign military', home: 'Home military' }[ac.military_origin] || 'Military'
    flags.push([label, '#ff938c'])
  }
  if (ac.interesting) flags.push(['Interesting', '#f6c369'])
  if (ac.rare) flags.push(['Rare', '#cea6ff'])
  if (ac.sighting_count === 1) flags.push(['Seen once', '#64d786'])
  return flags
}

function csvCell(value) {
  let text = String(value ?? '')
  // Imported names and registrations can otherwise be interpreted as spreadsheet formulas.
  if (typeof value === 'string' && /^\s*[=+@-]/.test(text)) text = "'" + text
  return '"' + text.replaceAll('"', '""') + '"'
}

function isoTime(timestamp) {
  return timestamp == null ? '' : new Date(timestamp * 1000).toISOString()
}

export function sightingsCsv(items, days, now = Date.now() / 1000) {
  const start = days == null ? '' : isoTime(now - days * 86400)
  const end = isoTime(now)
  const lines = [[
    'ICAO', 'Registration', 'Type', 'Operator or owner', 'Year', 'Country', 'Flags',
    'First seen UTC', 'Last seen UTC', 'Lifetime sessions (gap over 1 hour)',
    'Gap before latest recorded visit (seconds)', 'Aircraft of type (all time)',
    'Recorded visits of type (all time)', 'Window start UTC', 'Window end UTC',
  ].map(csvCell).join(',')]
  for (const ac of items) {
    lines.push([
      ac.icao, ac.registration, ac.type_code, ac.operator, ac.year, ac.country,
      sightingBadges(ac).map(([label]) => label).join(' | '),
      isoTime(ac.first_seen), isoTime(ac.last_seen), ac.sighting_count,
      ac.absence_seconds, ac.type_code ? ac.type_count : null,
      ac.type_code ? ac.type_flights_count : null, start, end,
    ].map(csvCell).join(','))
  }
  return lines.join('\r\n')
}
