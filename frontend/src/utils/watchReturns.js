// Match the registry's session boundary. A newly watched aircraft already
// on screen is the baseline, not a return. Keep history only for watched IDs.
export function watchReturns(lastSeen, entries, aircraft, now) {
  const next = new Map()
  const arrivals = []
  const live = new Map(aircraft.map(ac => [ac.icao, ac]))
  for (const entry of entries) {
    const ac = live.get(entry.icao)
    const previous = lastSeen.get(entry.icao)
    const inRange = ac && (entry.max_range_nm == null ||
      (ac.range_nm != null && ac.range_nm <= entry.max_range_nm))
    if (inRange && (previous === null || now - previous > 3600)) {
      arrivals.push({ icao: ac.icao, label: entry.label || ac.registration || ac.callsign || ac.icao })
    }
    next.set(entry.icao, inRange ? now : previous ?? null)
  }
  return { next, arrivals }
}
