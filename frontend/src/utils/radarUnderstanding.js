// How well one radar is understood, in plain words: whether its place is known, and whether its
// beam is being followed. The figures are the radar's own, from its fits and its sync.
import { formatAgo, formatKm } from './format.js'
import { STALE_FIT_S } from './radarOverview.js'
import { syncState } from './radarTiming.js'

const GOOD_SPREAD_KM = 5 // as far as a pin may be from the estimate and still agree with it

function place(radar, now) {
  const pin = radar.pin
  if (!radar.confirmed) return { tone: 'none', text: `Rough so far, from ${radar.fits} ${radar.fits === 1 ? 'fit' : 'fits'}` }
  if (pin && (pin.fits_elsewhere || !pin.agrees)) return { tone: 'warn', text: `In doubt: the estimate is ${formatKm(pin.distance_km)} from your pin` }
  const age = now - radar.last_seen
  const old = age > STALE_FIT_S ? `, last located ${formatAgo(radar.last_seen, now)}` : ''
  if (pin) return { tone: 'good', text: `Known: the estimate is ${formatKm(pin.distance_km)} from your pin${old}` }
  if (radar.pulse?.used) return { tone: 'good', text: `Known to about ${formatKm(radar.pulse.error_km)}, from pulse timing${old}` }
  if (radar.spread_km == null) return { tone: 'warn', text: `Estimated${old}` }
  const known = radar.spread_km <= GOOD_SPREAD_KM
  return { tone: known && !old ? 'good' : 'warn', text: `Estimated to about ${formatKm(radar.spread_km)}${old}` }
}

function beam(radar, offBeam) {
  const sync = syncState(radar.sync)
  if (offBeam && sync.key === 'locked') return { tone: 'warn', text: 'But most replies arrive while it points elsewhere', label: sync.label }
  const miss = radar.sync?.residual_deg
  const text = {
    locked: Number.isFinite(miss) ? `Replies typically arrive within ${miss.toFixed(1)}° of it` : 'Confirmed by recent replies',
    holding: 'No recent replies; carried on from the last good timing',
    acquiring: 'Its timing is being worked out, so the beam shown may be off',
  }[sync.key] ?? 'Its timing is not known now'
  return { tone: sync.key === 'locked' ? 'good' : sync.tone, text, label: sync.label }
}

// level: 1 to 3, for the bar. offBeam: whether the replies seen now contradict its beam.
export function understanding(radar, now, offBeam = false) {
  const where = place(radar, now)
  const turning = beam(radar, offBeam)
  const good = [where, turning].filter(part => part.tone === 'good').length
  const [level, title, tone] = good === 2 ? [3, 'Well understood', 'good']
    : radar.confirmed && good === 1 ? [2, 'Partly understood', 'warn'] : [1, 'Still learning', 'none']
  return { level, title, tone, place: where, beam: turning }
}

// The radar shown at work when none is open: the one shown before while it stays locked, else the
// nearest locked one. rows: as radarRow gives them.
export function liveRadar(rows, previousId = null) {
  const locked = (rows ?? []).filter(({ radar }) => radar.confirmed && !radar.ghost_of
    && syncState(radar.sync).key === 'locked')
  const far = row => row.from?.km ?? Infinity
  return locked.find(row => row.radar.id === previousId)
    ?? locked.reduce((best, row) => (best == null || far(row) < far(best) ? row : best), null)
}
