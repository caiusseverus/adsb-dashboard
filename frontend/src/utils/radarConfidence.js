// One radar's confidence, kept apart by what it is in: that it is a distinct radar, where it is,
// its rotation period, its current sweep timing, how fresh that is, and whether anything uses it.
// A well-placed radar can have poor timing, and a steady period can come with no phase lock, so
// no single badge is given. Each row has a state, a tone, and the figures behind it. The rules are
// the ones used elsewhere on the page; nothing here makes a new judgement.
import { SHIFT_FLOOR_KM, SHIFT_MIN_FITS, halvesShift, median, periodPpm } from './radarDetail.js'
import { describeSync, formatAgo, formatKm, timingReference } from './radarList.js'
import { STALE_FIT_S } from './radarOverview.js'

const CONFIRMED_FITS = 3 // backend radar/tracks.py _CONFIRMED_FITS

function row(label, state, tone, evidence) {
  return { label, state, tone, evidence }
}

function identification(detail) {
  if (detail.confirmed) return row('Identity', 'Confirmed', 'good', `${detail.fits} usable fits found it at this period and place; ${CONFIRMED_FITS} confirm a radar`)
  return row('Identity', 'Tentative', 'warn', `${detail.fits} of the ${CONFIRMED_FITS} usable fits that confirm a radar`)
}

// Repeatability: do the recent fits agree with each other over time? Not whether they are right.
function position(detail) {
  const fits = [...detail.recent].sort((a, b) => a.ts - b.ts)
  const moved = halvesShift(fits)
  if (!moved) return row('Position', 'Too few fits', 'none', `${fits.length} recent fit${fits.length === 1 ? '' : 's'}; ${SHIFT_MIN_FITS} are needed to compare older with newer`)
  const spread = detail.spread_km
  if (moved.km < SHIFT_FLOOR_KM) return row('Position', 'Steady', 'good', `newer and older fits less than ${formatKm(SHIFT_FLOOR_KM)} apart; spread ${formatKm(spread)}`)
  if (spread == null) return row('Position', 'Not measured', 'none', `newer fits ${formatKm(moved.km)} from older; no spread yet`)
  return moved.km > spread
    ? row('Position', 'Shifting', 'warn', `newer fits ${formatKm(moved.km)} from older, beyond their spread of ${formatKm(spread)}`)
    : row('Position', 'Steady', 'good', `newer fits ${formatKm(moved.km)} from older, within their spread of ${formatKm(spread)}`)
}

// Accuracy, as far as the page can check it: the fits against a pin placed from imagery.
function pinCheck(detail) {
  const pin = detail.pin
  if (!pin) return row('Pin check', 'No pin', 'none', 'nothing to check the fits against; set a pin from satellite imagery')
  const away = `fitted place ${formatKm(pin.distance_km)} from the pin`
  if (pin.overridden) return row('Pin check', 'Fits override it', 'warn', `${away}, far beyond their spread: timing uses the fitted place`)
  if (pin.fits_elsewhere) return row('Pin check', 'Fits clear of it', 'warn', `${away}, clear of their spread`)
  if (pin.agrees) return row('Pin check', 'Agrees', 'good', `${away}, within 5 km`)
  return row('Pin check', 'More than 5 km off', 'warn', away)
}

function period(detail) {
  const recent = detail.recent
  if (recent.length < 3) return row('Period', 'Few fits', 'none', `${detail.period_s.toFixed(4)} s from ${recent.length} recent fit${recent.length === 1 ? '' : 's'}`)
  const ppm = median(periodPpm(recent).map(point => Math.abs(point.value)))
  const ms = ppm * 1e-6 * detail.period_s * 1000
  // No threshold for a good period is agreed yet, so the figures speak and the tone stays neutral.
  return row('Period', 'Repeated', 'none', `${detail.period_s.toFixed(4)} s; ${recent.length} recent fits vary by a median ${Math.round(ppm)} ppm (${ms < 0.1 ? ms.toFixed(3) : ms.toFixed(2)} ms a turn)`)
}

// The sweep's current timing, from this radar's own sync.
function phase(detail) {
  const sync = describeSync(detail)
  if (!detail.sync) return row('Phase', detail.confirmed ? 'Not followed' : 'None', 'none', 'no sync reported for this radar lately')
  const word = sync.text.startsWith('Locked') ? 'Tracking' : sync.text.split(' · ')[0]
  return row('Phase', word, sync.tone, sync.text.startsWith('Locked') ? `${sync.text}; ${sync.title}` : sync.title)
}

function freshness(detail, now) {
  const age = now - detail.last_seen
  const sync = detail.sync?.age_s != null ? `; sync reported ${Math.round(detail.sync.age_s)} s ago` : ''
  const fit = `last usable fit ${formatAgo(detail.last_seen, now)}`
  if (!detail.confirmed) return row('Freshness', 'Tentative', 'none', fit + sync)
  return age > STALE_FIT_S
    ? row('Freshness', 'Stale', 'warn', `${fit}, over a day${sync}`)
    : row('Freshness', 'Current', 'good', fit + sync)
}

// What this radar's own sync measures from: its pin, unless its fits override it, else its fitted
// place. Until 15 Dec 2026 this row said whether the sync was the one used for its code.
function measuredFrom(detail) {
  const from = timingReference(detail)
  if (from.source === 'pin') return row('Measured from', 'Pin', 'good', `its sync measures from ${from.text}`)
  return row('Measured from', 'Fitted place', from.overrideKm != null ? 'warn' : 'none', `its sync measures from ${from.text}`)
}

export function confidenceRows(detail, now) {
  return [identification(detail), position(detail), pinCheck(detail), period(detail), phase(detail), freshness(detail, now), measuredFrom(detail)]
}
