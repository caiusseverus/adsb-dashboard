import { EMERGENCY_SQUAWKS } from './squawks.js'

export function emergencyLabel(ac) {
  const reported = ac.emergency && ac.emergency !== 'none' ? ac.emergency : null
  return EMERGENCY_SQUAWKS[ac.squawk] || reported
}

export const filters = {
  military: ['Military', ac => ac.military],
  mlat: ['MLAT', ac => ac.mlat],
  interesting: ['Interesting', ac => ac.interesting],
  emergency: ['Emergency', emergencyLabel],
  acas: ['ACAS', (ac, ctx) => ac.acas_ra_active || ctx.threats.has(ac.icao)],
  watched: ['Watchlist', (ac, ctx) => ctx.watched.has(ac.icao.toUpperCase())],
  position: ['Positioned', ac => ac.lat != null && ac.lon != null],
  missing: ['No position', ac => ac.lat == null || ac.lon == null],
  climbing: ['Climbing', ac => ac.vertical_rate_fpm > 0],
  descending: ['Descending', ac => ac.vertical_rate_fpm < 0],
  new: ['New (<5 min)', (ac, ctx) => ac.tracked_s != null && ac.tracked_s + ctx.elapsed < 300],
  first: ['First visit', ac => ac.sighting_count === 1],
}

export function selectTraffic(aircraft, query, { active, range, altitude }, ctx) {
  const terms = query.toLowerCase().trim().split(/\s+/).filter(Boolean)
  const counts = Object.fromEntries(Object.keys(filters).map(key => [key, 0]))
  const matches = aircraft.filter(ac => {
    if (terms.length) {
      const text = [ac.icao, ac.registration, ac.callsign, ac.type_code, ac.type_full_name,
        ac.operator, ac.country, ac.squawk].join(' ').toLowerCase()
      if (!terms.every(term => text.includes(term))) return false
    }
    if (range !== '' && (ac.range_nm == null || ac.range_nm > Number(range))) return false
    if (altitude !== '' && (ac.altitude == null || ac.altitude > Number(altitude))) return false
    // Counts describe the searched population before intersecting category filters.
    for (const key of Object.keys(filters)) {
      if (filters[key][1](ac, ctx)) counts[key]++
    }
    return active.every(key => filters[key][1](ac, ctx))
  })
  return { counts, matches }
}

export function toggleFilter(active, key) {
  if (active.includes(key)) return active.filter(item => item !== key)
  const opposite = { climbing: 'descending', descending: 'climbing', position: 'missing', missing: 'position' }
  return [...active.filter(item => item !== opposite[key]), key]
}

export function retainOrder(order, aircraft) {
  const present = new Set(aircraft.map(ac => ac.icao))
  const retained = order.filter(id => present.delete(id))
  return [...retained, ...present]
}
