// One radar's confidence, kept apart by what it is in: that it is a distinct radar, where it is,
// its rotation period, its current sweep timing, how fresh that is, and whether anything uses it.
// A well-placed radar can have poor timing, and a steady period can come with no phase lock, so
// no single badge is given. Each row has a state, a tone, and the figures behind it. The rules are
// the ones used elsewhere on the page; nothing here makes a new judgement.
import { SHIFT_FLOOR_KM, halvesShift, median, periodPpm } from './radarDetail.js'
import { fmtPeriod, formatKm } from './format.js'
import { describeSync, timingReference } from './radarList.js'
import { STALE_FIT_S } from './radarOverview.js'

function row(label, state, tone, evidence = '') {
  return { label, state, tone, evidence }
}

function identification(detail) {
  const fits = `${detail.fits} ${detail.fits === 1 ? 'fit' : 'fits'}`
  return detail.confirmed ? row('Radar', 'Located', 'good', fits) : row('Radar', 'Possible', 'warn', fits)
}

// Repeatability: do the recent fits agree with each other over time? Not whether they are right.
function position(detail) {
  const fits = [...detail.recent].sort((a, b) => a.ts - b.ts)
  const moved = halvesShift(fits)
  if (!moved) return row('Location', 'Too few fits', 'none', `${fits.length} recent`)
  const spread = detail.spread_km
  const within = spread == null ? '' : `±${formatKm(spread)}`
  if (moved.km < SHIFT_FLOOR_KM) return row('Location', 'Steady', 'good', within)
  const evidence = [`newer fits ${formatKm(moved.km)} from older`, within].filter(Boolean).join(', ')
  if (spread == null) return row('Location', 'Not measured', 'none', evidence)
  return moved.km > spread ? row('Location', 'Shifting', 'warn', evidence) : row('Location', 'Steady', 'good', evidence)
}

// Accuracy, as far as the page can check it: the fits against a pin placed from imagery.
function pinCheck(detail) {
  const pin = detail.pin
  if (!pin) return row('Pin', 'None', 'none')
  const away = `${formatKm(pin.distance_km)} from pin`
  return pin.agrees && !pin.fits_elsewhere ? row('Pin', 'Agrees', 'good', away) : row('Pin', 'Check it', 'warn', away)
}

function period(detail) {
  const recent = detail.recent
  if (recent.length < 3) return row('Rotation', 'Few fits', 'none', `${detail.period_s.toFixed(4)} s from ${recent.length} recent fit${recent.length === 1 ? '' : 's'}`)
  const ppm = median(periodPpm(recent).map(point => Math.abs(point.value)))
  const ms = ppm * 1e-6 * detail.period_s * 1000
  // No threshold for a good period is agreed yet, so the figures speak and the tone stays neutral.
  return row('Rotation', 'Repeated', 'none', `${detail.period_s.toFixed(4)} s; ${recent.length} recent fits vary by a median ${Math.round(ppm)} ppm (${ms < 0.1 ? ms.toFixed(3) : ms.toFixed(2)} ms a turn)`)
}

// The sweep's current timing, from this radar's own sync.
function phase(detail) {
  const sync = describeSync(detail)
  return row('Sync', sync.text === '—' ? 'None' : sync.text, sync.tone, [sync.reason, sync.title].filter(Boolean).join('; '))
}

function freshness(detail, now) {
  const age = now - detail.last_seen
  const tone = !detail.confirmed ? 'none' : age > STALE_FIT_S ? 'warn' : 'good'
  return row('Last located', age < 60 ? 'Just now' : `${fmtPeriod(age)} ago`, tone)
}

function measuredFrom(detail) {
  const from = timingReference(detail)
  if (!from.source) return row('Measured from', 'Unknown', 'none', from.text)
  const pin = from.source === 'pin'
  return row('Measured from', pin ? 'Pin' : 'Estimate', from.mismatch ? 'warn' : pin ? 'good' : 'none', from.text)
}

export function confidenceRows(detail, now) {
  return [identification(detail), position(detail), pinCheck(detail), period(detail), phase(detail), freshness(detail, now), measuredFrom(detail)]
}
