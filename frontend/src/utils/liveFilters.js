import { emergencyLabel, isMlatPosition } from './category.js'

export const filters = {
  military: ['Military', ac => ac.military],
  mlat: ['MLAT', isMlatPosition],
  interesting: ['Interesting', ac => ac.interesting],
  emergency: ['Emergency', emergencyLabel],
  acas: ['ACAS', (ac, ctx) => ac.acas_ra_active || ctx.threats.has(ac.icao)],
  watched: ['Watchlist', (ac, ctx) => ctx.watched.has(ac.icao.toUpperCase())],
  position: ['Has position', ac => ac.lat != null && ac.lon != null],
  missing: ['No position', ac => ac.lat == null || ac.lon == null],
  climbing: ['Climbing', ac => ac.vertical_rate_fpm > 0],
  descending: ['Descending', ac => ac.vertical_rate_fpm < 0],
  new: ['Appeared <5 min', (ac, ctx) => ac.tracked_s != null && ac.tracked_s + ctx.elapsed < 300],
  first: ['First visit', ac => ac.sighting_count === 1],
}

/** Aircraft that another one's ACAS advisory is about. */
export function acasThreats(aircraft) {
  return new Set(aircraft.filter(ac => ac.acas_ra_active && ac.acas_threat_icao).map(ac => ac.acas_threat_icao))
}

/** The one-choice filter of the Map and Sky pages. */
export const TRAFFIC_CHOICES = ['all', 'military', 'interesting', 'mlat', 'emergency', 'acas']
export function passesChoice(ac, choice, threats) {
  return choice === 'all' || Boolean(filters[choice][1](ac, { threats }))
}

/** A test for the typed search: every word must appear in one of the fields. */
export function searchMatcher(query) {
  const terms = query.toLowerCase().trim().split(/\s+/).filter(Boolean)
  return ac => {
    if (!terms.length) return true
    const text = [ac.icao, ac.registration, ac.callsign, ac.type_code, ac.type_full_name,
      ac.operator, ac.country, ac.squawk].join(' ').toLowerCase()
    return terms.every(term => text.includes(term))
  }
}

export function selectTraffic(aircraft, query, { active, range, altitude }, ctx) {
  const found = searchMatcher(query)
  const counts = Object.fromEntries(Object.keys(filters).map(key => [key, 0]))
  const matches = aircraft.filter(ac => {
    if (!found(ac)) return false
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
