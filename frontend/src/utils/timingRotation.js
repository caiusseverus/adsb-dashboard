import { BURST_GAP_US } from './timingBursts.js'

// Each code's found radars, as radarChoices gives them, for the codes a fold can be drawn for.
// Until 15 Dec 2026 each code had one period of its own, from /api/radar/iids (rotationPeriods).
export function codePeriods(tracks) {
  const periods = new Map()
  for (const iid of new Set((tracks ?? []).map(track => track.iid))) {
    if (!Number.isInteger(iid) || iid < 1 || iid === 16 || iid > 79) continue
    const choices = radarChoices(tracks, iid)
    if (choices.length) periods.set(iid, choices)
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
export function foldArrivals(previous, arrivals, nowUs, windowS, periodUs, events = [], iid) {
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
  const aircraft = new Map()
  for (const event of events) {
    if (event.df === 11 && event.iid === iid && event.icao && event.arrival_us >= start) {
      aircraft.set(event.arrival_us, event.icao)
    }
  }
  // Lanes are in arrival order. Reuse the first visible point's height
  // when the start of a burst has already faded out.
  const last = new Map()
  for (const time of arrivals) {
    if (time < start || time > nowUs) continue
    const prior = points.get(time)
    const icao = aircraft.get(time) ?? prior?.icao
    const previousReply = last.get(icao)
    const bits = Math.imul(time ^ (time >>> 16), 0x9e3779b1)
    const y = previousReply && time - previousReply.time <= BURST_GAP_US
      ? previousReply.y : prior?.y ?? (bits >>> 0) / 4294967296
    if (icao) last.set(icao, { time, y })
    if (!prior || prior.y !== y || prior.icao !== icao) {
      points.set(time, { x: prior?.x ?? phaseAt(time), y, icao })
    }
  }
  return { nowUs, phase: phaseAt(nowUs), points }
}

export function pointOpacity(ageUs, lifetimeUs) {
  if (ageUs < 0 || ageUs >= lifetimeUs) return 0
  return 1 - ageUs / lifetimeUs
}

// The radars on a code to fold and plot at, each at its own period: its sync's while that is
// usable, else its fitted one (period_source says which; fit_period_s keeps the fitted one).
// Until 15 Dec 2026 this was always the fitted period, and the code's own timing was offered too.
export function radarChoices(tracks, iid) {
  if (iid === 0 || iid === 16) return []
  return tracks.filter(track => track.iid === iid && track.confirmed && track.id != null &&
    Number.isFinite(track.period_s) && track.period_s >= 0.1)
    .map(track => {
      const synced = track.sync?.usable && Number.isFinite(track.sync.period_s) && track.sync.period_s >= 0.1
      return { ...track, fit_period_s: track.period_s, period_s: synced ? track.sync.period_s : track.period_s, period_source: synced ? 'sync' : 'fit' }
    })
}

// The radar a code's fold follows unless one is chosen: the first with a usable sync, else the first.
export function defaultChoice(choices) {
  return choices.find(track => track.period_source === 'sync') ?? choices[0] ?? null
}
