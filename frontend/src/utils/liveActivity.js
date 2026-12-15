import { emergencyLabel } from './liveFilters.js'
import { rangeBearing } from './liveTraffic.js'
import { watchReturns } from './watchReturns.js'
import { EMERGENCY_SQUAWKS } from './squawks.js'

export const recentMs = 5 * 60 * 1000

function identity(ac) {
  return [ac.callsign?.trim(), ac.registration].filter(Boolean).join(' · ') || ac.icao
}

function detail(ac) {
  return [ac.type_code, ac.range_nm != null && rangeBearing(ac.range_nm, ac.bearing_deg)]
    .filter(Boolean).join(' · ')
}

function endReason(event, ac) {
  if (!ac) return 'Track lost'
  if (event.kind === 'ACAS') {
    // A timeout leaves the description intact. Explicit termination clears it.
    if (ac.acas_ra_desc === null && event.hasDescription) return 'Cleared'
    return ac.acas_ra_desc ? 'Expired' : 'No longer reported'
  }
  return 'No longer reported'
}

export function updateActivity(previous, aircraft, entries, now) {
  // Do not infer arrivals during a reconnect or a gap in snapshot delivery.
  const continuous = previous && now - previous.time < 3000
  const watch = watchReturns(continuous ? previous.watch : new Map(), entries ?? [], aircraft, now / 1000)
  const current = new Map(aircraft.map(ac => [ac.icao, ac]))
  const active = new Map()
  const recent = []
  const firstSeen = new Map(previous?.firstSeen)
  for (const [id, time] of firstSeen) {
    if (!current.has(id) && now - time > 3600000) firstSeen.delete(id)
  }

  function report(ac, kind, description) {
    const key = kind + '-' + ac.icao
    active.set(key, {
      key, kind, icao: ac.icao, label: identity(ac), description,
      time: previous?.active.get(key)?.time ?? now,
      hasDescription: Boolean(ac.acas_ra_desc),
    })
  }

  for (const ac of aircraft) {
    const emergency = emergencyLabel(ac)
    if (emergency) {
      const code = EMERGENCY_SQUAWKS[ac.squawk] ? ac.squawk + ' · ' : ''
      report(ac, 'Emergency', code + emergency)
    }
    if (ac.acas_ra_active) {
      const other = current.get(ac.acas_threat_icao)
      const related = other ? identity(other) : ac.acas_threat_icao
      report(ac, 'ACAS', [
        ac.acas_ra_corrective && 'Corrective',
        ac.acas_ra_desc || 'Resolution advisory',
        related && 'Related aircraft ' + related,
      ].filter(Boolean).join(' · '))
    }
    if (ac.sighting_count === 1) {
      if (continuous && !firstSeen.has(ac.icao) && !previous.ids.has(ac.icao)) {
        recent.push({ key: 'first-' + ac.icao, kind: 'First visit', icao: ac.icao,
          label: identity(ac), description: detail(ac), time: now })
      }
      firstSeen.set(ac.icao, now)
    }
  }
  for (const arrival of watch.arrivals) {
    recent.unshift({ ...arrival, key: 'watch-' + arrival.icao, kind: 'Watchlist',
      description: detail(current.get(arrival.icao)), time: now })
  }
  for (const event of previous?.active.values() ?? []) {
    if (active.has(event.key)) continue
    const ac = current.get(event.icao)
    const state = continuous ? endReason(event, ac) : 'Not seen after gap'
    recent.unshift({ ...event, state, time: now })
  }
  for (const event of previous?.recent ?? []) {
    if (now - event.time < recentMs && !active.has(event.key)) recent.push(event)
  }
  return {
    active, recent: recent.slice(0, 30), ids: new Set(current.keys()), firstSeen,
    time: now, watch: watch.next, arrivals: watch.arrivals,
  }
}
