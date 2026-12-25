import { radarLabel } from './radarList.js'
import { syncState } from './radarTiming.js'

// How the whole system is doing, in figures, from the radar list as the page already reads it.

export const STALE_FIT_S = 24 * 3600 // a confirmed radar without a usable fit for this long has gone quiet

// How far the estimates of the pinned radars are from their pins; each bin holds those below its limit.
export const PIN_BINS = [
  { below: 0.1, label: 'Under 100 m' },
  { below: 0.25, label: '100 to 250 m' },
  { below: 0.5, label: '250 to 500 m' },
  { below: 1.852, label: '500 m to 1 nm' },
  { below: Infinity, label: 'Over 1 nm' },
]

// The smallest value that at least this share of the values do not exceed. sorted: lowest first.
const quantile = (sorted, share) => sorted.length ? sorted[Math.max(0, Math.ceil(share * sorted.length) - 1)] : null

// A radar without sync data counts as searching: either way its beam is not known.
const stateOf = radar => {
  const { key } = syncState(radar.sync)
  return key === 'noData' ? 'searching' : key
}

/** The figures of the overview; radars: the list without copies, or null until read. */
export function radarOverview(radars, now) {
  if (!radars) return null
  const located = radars.filter(radar => radar.confirmed)
  const within = seconds => located.filter(radar => now - radar.last_seen <= seconds).length
  const states = { locked: 0, holding: 0, acquiring: 0, searching: 0 }
  for (const radar of located) states[stateOf(radar)] += 1
  const pinned = located.filter(radar => Number.isFinite(radar.pin?.distance_km))
  const distances = pinned.map(radar => radar.pin.distance_km).sort((a, b) => a - b)
  return {
    located: located.length,
    possible: radars.length - located.length,
    newThisWeek: located.filter(radar => now - radar.first_seen <= 7 * 86400).length,
    lastDay: within(STALE_FIT_S),
    lastHour: within(3600),
    states,
    pins: {
      count: pinned.length,
      median_km: quantile(distances, 0.5),
      p90_km: quantile(distances, 0.9),
      bins: PIN_BINS.map(({ label, below }, i) => ({
        label, count: distances.filter(km => km < below && km >= (PIN_BINS[i - 1]?.below ?? 0)).length,
      })),
      doubtful: pinned.filter(({ pin }) => pin.overridden || pin.fits_elsewhere || !pin.agrees)
        .sort((a, b) => b.pin.distance_km - a.pin.distance_km)
        .map(radar => ({ id: radar.id, label: radarLabel(radar), note: radar.pin.note ?? null, km: radar.pin.distance_km })),
    },
  }
}

/** What the system is doing now, in one line. codes: how many were heard lately, or null if not known. */
export function describeActivity(overview, codes, locating) {
  const count = (n, word) => `${n} ${word}${n === 1 ? '' : 's'}`
  const parts = [
    codes != null && `listening to ${count(codes, 'code')}`,
    `following ${count(overview.states.locked, 'radar')}`,
    locating && 'locating aircraft',
  ].filter(Boolean).join(', ')
  return `${parts[0].toUpperCase()}${parts.slice(1)}.`
}
