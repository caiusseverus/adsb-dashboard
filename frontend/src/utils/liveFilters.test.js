import test from 'node:test'
import assert from 'node:assert/strict'
import { selectTraffic, toggleFilter, retainOrder, emergencyLabel } from './liveFilters.js'

const rows = [
  { icao: 'A', callsign: 'BAW12', registration: 'G-TEST', altitude: 8000, range_nm: 15, military: true, tracked_s: 298 },
  { icao: 'B', callsign: 'BAW33', range_nm: 20, military: true, tracked_s: 450 },
]
const ctx = { elapsed: 1, threats: new Set(['B']), watched: new Set(['A']) }

test('search intersects categories and limits without treating unknown altitude as zero', () => {
  const options = { active: ['military', 'watched'], range: '20', altitude: '' }
  const result = selectTraffic(rows, 'bAw', options, ctx)
  assert.deepEqual(result.matches, [rows[0]])
  assert.equal(result.counts.military, 2)
  assert.equal(result.counts.acas, 1)
  assert.equal(result.counts.new, 1)
  assert.deepEqual(selectTraffic(rows, '', { ...options, active: [], altitude: '8000' }, ctx).matches, [rows[0]])
  assert.equal(selectTraffic(rows, 'g-test baw', options, ctx).matches.length, 1)
  assert.deepEqual(toggleFilter(['position', 'military'], 'missing'), ['military', 'missing'])
})

test('frozen rows drop departures and append newcomers', () => {
  assert.deepEqual(retainOrder(['B', 'C', 'A'], [...rows, { icao: 'D' }]), ['B', 'A', 'D'])
})

test('emergency state covers squawks and explicit reports', () => {
  assert.equal(emergencyLabel({ emergency: 'none' }), null)
  assert.equal(emergencyLabel({ emergency: 'general' }), 'general')
  assert.ok(emergencyLabel({ squawk: '7700' }))
})
