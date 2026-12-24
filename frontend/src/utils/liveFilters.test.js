import test from 'node:test'
import assert from 'node:assert/strict'
import { selectTraffic, toggleFilter, retainOrder, acasThreats, passesChoice, searchMatcher } from './liveFilters.js'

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

test('the Map and Sky choices agree with the Live filters', () => {
  const threats = acasThreats([{ icao: 'A', acas_ra_active: true, acas_threat_icao: 'B' }])
  assert.equal(passesChoice({ icao: 'B' }, 'acas', threats), true)
  assert.equal(passesChoice({ icao: 'C' }, 'acas', threats), false)
  assert.equal(passesChoice({ icao: 'C', emergency: 'minfuel' }, 'emergency', threats), true)
  assert.equal(passesChoice({ icao: 'C' }, 'all', threats), true)
  assert.equal(searchMatcher(' g-test  BAW')(rows[0]), true)
  assert.equal(searchMatcher('')(rows[1]), true)
})
