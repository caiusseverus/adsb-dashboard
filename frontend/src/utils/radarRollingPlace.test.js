import test from 'node:test'
import assert from 'node:assert/strict'
import { rollingPlaceBreaks, rollingPlacePoints, rollingPlaceTrail } from './radarRollingPlace.js'

test('rolling snapshots preserve observation order and break at real gaps', () => {
  const row = (ts, distance_km, new_segment = false) => ({ ts, distance_km, new_segment })
  const detail = { pin: {}, relative_to: 'pin', rolling_place_history: [
    row(10, 0), row(20, 0.1), row(21, null), row(22, 4), row(4, 3), row(5, 2, true), row(6, 1), row(8000, 0),
  ] }
  const points = rollingPlacePoints(detail)
  assert.deepEqual(points.map(p => p.ts), [10, 20, 22, 4, 5, 6, 8000])
  assert.deepEqual(points.map(p => p.value), [0, .1, 4, 3, 2, 1, 0])
  assert.deepEqual(rollingPlaceBreaks(points), [true, false, true, true, true, false, true])
  assert.deepEqual(rollingPlacePoints({ ...detail, pin: null }), [])
  assert.deepEqual(rollingPlacePoints({ ...detail, rolling_place_history: undefined }), [])
})

test('north-up trail accepts known unpinned projection and preserves missing-shape gaps', () => {
  const detail = { relative_to: 'place', rolling_place_history: [
    { ts: 20, east_km: -1, north_km: 2, distance_km: null, new_segment: false },
    { ts: 21, east_km: 0, north_km: null },
    { ts: 22, east_km: 0, north_km: -1, distance_km: null, new_segment: false },
  ] }
  const points = rollingPlaceTrail(detail)
  assert.deepEqual(points.map(p => [p.east_km, p.north_km]), [[-1, 2], [0, -1]])
  assert.deepEqual(rollingPlaceBreaks(points), [true, true])
  assert.deepEqual(rollingPlacePoints(detail), [])
  assert.deepEqual(rollingPlaceTrail({ ...detail, relative_to: 'pin', pin: null }), [])
  assert.deepEqual(rollingPlaceTrail({ ...detail, relative_to: 'pin', pin: {} }), points)
  assert.deepEqual(rollingPlaceTrail({ relative_to: 'place' }), [])
})
