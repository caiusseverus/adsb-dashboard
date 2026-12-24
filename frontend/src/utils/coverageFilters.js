import { replaySegments } from './coverageReplay.js'
import { TYPE_GROUPS } from './typeGroups.js'

export const emptyFilters = {
  icao: '', operator: '', type: '', group: '', military: false, source: '',
  bearing_from: '', bearing_to: '', min_alt: '', max_alt: '', min_range: '', max_range: '',
}

/** What is wrong with the limits, or ''. A bearing may run through north, so its order is free. */
export function filterProblem(filters) {
  for (const [name, key] of [['altitude', 'alt'], ['range', 'range']]) {
    const low = filters['min_' + key], high = filters['max_' + key]
    if (low !== '' && high !== '' && +low > +high) return `The lowest ${name} is above the highest.`
  }
  return ''
}

export function matchesAircraft(ac, filters) {
  const group = TYPE_GROUPS.find(g => g.value === filters.group)
  return (!filters.icao || ac.icao === filters.icao)
    && (!filters.operator || ac.operator === filters.operator)
    && (!filters.type || ac.type_code === filters.type)
    && (!filters.military || ac.military)
    && (!group || (group.category
      ? ac.type_category?.startsWith(group.category) || ac.tg_idx === TYPE_GROUPS.indexOf(group)
      : group.types.includes(ac.type_code)))
}

export function matchesPosition(filters, alt, range, mlat, bearing) {
  const from = Number(filters.bearing_from || 0)
  const to = filters.bearing_to === '' ? 360 : Number(filters.bearing_to)
  if (from <= to ? bearing < from || bearing > to : bearing < from && bearing > to) return false
  return (!filters.source || (filters.source === 'mlat') === Boolean(mlat))
    && (filters.min_alt === '' || alt >= +filters.min_alt)
    && (filters.max_alt === '' || alt <= +filters.max_alt)
    && (filters.min_range === '' || range >= +filters.min_range)
    && (filters.max_range === '' || range <= +filters.max_range)
}

export function coverageParams(filters, days, maxPoints) {
  const params = new URLSearchParams({ days, max_points: maxPoints })
  for (const key of ['icao','operator','bearing_from','bearing_to','min_alt','max_alt','min_range','max_range']) {
    if (filters[key] !== '') params.set(key, filters[key])
  }
  if (filters.source) params.set(filters.source, 'true')
  if (filters.military) params.set('military', 'true')
  const group = TYPE_GROUPS.find(g => g.value === filters.group)
  if (filters.type) params.set('type_codes', filters.type)
  else if (group?.category) params.set('type_category_prefix', group.category)
  else if (group) params.set('type_codes', group.types.join(','))
  return params
}

// Fill free colour slots from `ranked`, most frequent first. Used slots keep
// their colour as live aircraft arrive and depart.
export function extendPalette(names, ranked) {
  const next = new Set(names)
  for (const name of ranked) {
    if (next.size >= 10) break
    next.add(name)
  }
  return next.size === names.length ? names : [...next]
}

export function replayWindow(data) {
  const tracks = data.tracks.flatMap(t => replaySegments(t, data.max_range_nm))
  let first = Infinity, last = -Infinity
  for (const track of tracks) {
    first = Math.min(first, track.points[0][0])
    last = Math.max(last, track.points.at(-1)[0])
  }
  if (!tracks.length) return null
  const utc = dt => new Date((data.start_ts + dt) * 1000).toISOString().slice(5, 19).replace('T', ' ')
  return { ...data, tracks, first, last, label: utc(first) + ' – ' + utc(last) + ' UTC'
    + (data.interval_s ? ' · ' + data.interval_s + 's interval' : '') }
}
