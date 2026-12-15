import assert from 'node:assert/strict'
import test from 'node:test'
import { confidenceRows } from './radarConfidence.js'

const NOW = 2_000_000_000
const fits = (n, east = () => 0) => Array.from({ length: n }, (_, i) => ({ ts: NOW - (n - i) * 3600, east_km: east(i), north_km: 0, period_s: 4.826 * (1 + (i % 2 ? 2e-6 : -2e-6)) }))
const detail = extra => ({
  iid: 38, confirmed: true, fits: 40, period_s: 4.826, spread_km: 0.3, last_seen: NOW - 600, timing: true,
  recent: fits(10), pin: { distance_km: 0.4, agrees: true, fits_elsewhere: false, overridden: false },
  sync: { present: true, usable: true, holdover: false, jitter_deg: 1.5, sync_frames: 50, rejected_frames: 2, bursts: 300, age_s: 3 },
  ...extra,
})
const byLabel = rows => Object.fromEntries(rows.map(r => [r.label, r]))

test('a well-found radar: every judged row good, the period left neutral', () => {
  const rows = byLabel(confidenceRows(detail(), NOW))
  assert.deepEqual(Object.keys(rows), ['Identity', 'Position', 'Pin check', 'Period', 'Phase', 'Freshness', 'Measured from'])
  assert.deepEqual(Object.values(rows).map(r => [r.state, r.tone]), [
    ['Confirmed', 'good'], ['Steady', 'good'], ['Agrees', 'good'], ['Repeated', 'none'], ['Tracking', 'good'], ['Current', 'good'], ['Pin', 'good'],
  ])
  assert.equal(rows.Period.evidence, '4.8260 s; 10 recent fits vary by a median 2 ppm (0.010 ms a turn)')
  assert.equal(rows.Freshness.evidence, 'last usable fit 10 min ago; sync reported 3 s ago')
})

test('placed well but timed poorly: the rows disagree, as they should', () => {
  const rows = byLabel(confidenceRows(detail({ timing: false, sync: { present: true, usable: false, holdover: true, sync_frames: 4, rejected_frames: 96, bursts: 201 } }), NOW))
  assert.deepEqual([rows.Position.state, rows.Phase.state, rows.Phase.tone], ['Steady', 'Holding', 'warn'])
  assert.match(rows.Phase.evidence, /4 of 100 frames agreed · 201 bursts held/)
})

test('position compares newer fits with older, against their spread', () => {
  const moving = byLabel(confidenceRows(detail({ recent: fits(10, i => (i < 5 ? 0 : 1)) }), NOW))
  assert.deepEqual([moving.Position.state, moving.Position.evidence], ['Shifting', 'newer fits 1.0 km from older, beyond their spread of 300 m'])
  const few = byLabel(confidenceRows(detail({ recent: fits(4) }), NOW))
  assert.deepEqual([few.Position.state, few.Position.tone], ['Too few fits', 'none'])
})

test('pin, tentative, stale and unfollowed cases', () => {
  const pinOff = byLabel(confidenceRows(detail({ pin: { distance_km: 9.1, agrees: false, fits_elsewhere: true, overridden: true } }), NOW))
  assert.deepEqual([pinOff['Pin check'].state, pinOff['Pin check'].tone], ['Fits override it', 'warn'])
  assert.equal(byLabel(confidenceRows(detail({ pin: null }), NOW))['Pin check'].state, 'No pin')
  const tentative = byLabel(confidenceRows(detail({ confirmed: false, fits: 2, recent: fits(2), sync: null, timing: false }), NOW))
  assert.deepEqual([tentative.Identity.state, tentative.Identity.evidence, tentative.Period.state, tentative.Phase.state, tentative.Freshness.state],
    ['Tentative', '2 of the 3 usable fits that confirm a radar', 'Few fits', 'None', 'Tentative'])
  const stale = byLabel(confidenceRows(detail({ last_seen: NOW - 3 * 86400, sync: null }), NOW))
  assert.deepEqual([stale.Freshness.state, stale.Phase.state], ['Stale', 'Not followed'])
})

test('the radar\'s own sync measures from its pin, else its fitted place; never its code', () => {
  // Until 15 Dec 2026 an "In use" row said whether this radar's sync was the one its code used.
  for (const timing of [true, false]) {
    const row = byLabel(confidenceRows(detail({ timing }), NOW))['Measured from']
    assert.deepEqual([row.state, row.tone, row.evidence], ['Pin', 'good', 'its sync measures from its pin'])
    assert.doesNotMatch(`${row.state} ${row.evidence}`, /code|II-|SI-|used|chosen/i)
  }
  const overridden = byLabel(confidenceRows(detail({ pin: { distance_km: 9.1, agrees: false, fits_elsewhere: true, overridden: true } }), NOW))['Measured from']
  assert.deepEqual([overridden.state, overridden.tone], ['Fitted place', 'warn'])
  assert.deepEqual(byLabel(confidenceRows(detail({ pin: null }), NOW))['Measured from'].state, 'Fitted place')
})

test('a radar with no sync reported says so', () => {
  const rows = byLabel(confidenceRows(detail({ sync: null }), NOW))
  assert.equal(rows.Phase.state, 'Not followed', 'no sync reported, and the panel says so in both rows')
})
