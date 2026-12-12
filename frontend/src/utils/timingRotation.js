export function rotationPeriods(rows) {
  const periods = new Map()
  for (const { iid, period_s } of rows) {
    if (!Number.isInteger(iid) || iid < 1 || iid === 16 || iid > 79) continue
    if (Number.isFinite(period_s) && period_s >= 0.1) periods.set(iid, period_s)
  }
  return periods
}

// Only project a particular aircraft's recurrence. An IID may cover several
// sites, and the radar engine's display period alone supplies no beam phase.
export function repeatReference(events, iid, periodUs, nowUs, preferred) {
  const lastByAircraft = new Map()
  let best = null
  for (const { df, icao, arrival_us: time, iid: code } of events) {
    if (df !== 11 || code !== iid || !icao || time > nowUs || nowUs - time > 2.5 * periodUs) continue
    const previous = lastByAircraft.get(icao)
    if (previous != null && time - previous < periodUs * 0.1) continue
    lastByAircraft.set(icao, time)
    if (previous == null || nowUs - time > 1.5 * periodUs) continue
    const error = Math.abs(time - previous - periodUs)
    if (error > periodUs * 0.02) continue
    if (!best || icao === preferred || (best.icao !== preferred && error < best.error)) {
      best = { icao, time, error }
    }
  }
  return best
}

// Integrate phase between receiver samples so period refinements affect only
// future arrivals. The timing epoch and selected radar own this history.
export function foldArrivals(previous, arrivals, nowUs, windowS, periodUs) {
  const start = nowUs - windowS * 1e6
  const anchor = previous?.nowUs ?? nowUs
  const phase = previous?.phase ?? 0
  const phaseAt = time => {
    const turns = phase + (time - anchor) / periodUs
    return turns - Math.floor(turns)
  }
  const points = new Map()
  for (const [time, point] of previous?.points ?? []) {
    if (time >= start) points.set(time, point)
  }
  for (const time of arrivals) {
    if (time < start || time > nowUs || points.has(time)) continue
    // Stable vertical spread even for closely spaced arrivals.
    const bits = Math.imul(time ^ (time >>> 16), 0x9e3779b1)
    points.set(time, { x: phaseAt(time), y: (bits >>> 0) / 4294967296 })
  }
  return { nowUs, phase: phaseAt(nowUs), points }
}

export function pointOpacity(ageUs, lifetimeUs) {
  if (ageUs < 0 || ageUs >= lifetimeUs) return 0
  return 1 - ageUs / lifetimeUs
}

export function radarChoices(tracks, iid) {
  if (iid === 0 || iid === 16) return []
  return tracks.filter(track => track.iid === iid && track.confirmed && track.id != null &&
    Number.isFinite(track.period_s) && track.period_s >= 0.1)
}
