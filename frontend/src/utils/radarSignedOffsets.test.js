import test from 'node:test'
import assert from 'node:assert/strict'
import { radarSignedOffsets } from './radarSignedOffsets.js'

test('signed histories retain real times, same pin, and independent axis gaps', () => {
  const detail = {
    pin: {}, relative_to: 'pin', place_offset: { east_km: 0, north_km: -1 },
    stationary: { center_offset: { east_km: 2, north_km: null } },
    recent: [{ ts: 210, east_km: -2, north_km: 0 }, null, { ts: 100, east_km: 3, north_km: null },
      { ts: 105, east_km: null, north_km: 2 }, { ts: 0, east_km: 3, north_km: 4 }],
  }
  const [east, north] = radarSignedOffsets(detail)
  assert.deepEqual(east.points, [{ ts: 100, value: 3 }, { ts: 210, value: -2 }])
  assert.deepEqual(north.points, [{ ts: 105, value: 2 }, { ts: 210, value: 0 }])
  assert.deepEqual(east.references.map(({ value }) => value), [0, 2])
  assert.deepEqual(north.references.map(({ value }) => value), [-1])
  assert.equal(detail.recent[0].ts, 210)
})

test('older detail payloads, missing arrays and unpinned radars do not manufacture data', () => {
  assert.equal(radarSignedOffsets(), null)
  assert.equal(radarSignedOffsets({ relative_to: 'place' }), null)
  assert.equal(radarSignedOffsets({ relative_to: 'pin', pin: null }), null)
  const [east, north] = radarSignedOffsets({
    pin: {}, relative_to: 'pin', stationary: { center: { lat: 1, lon: 2 } },
    recent: [{ ts: NaN, east_km: 0 }, { ts: 100, east_km: '0', north_km: Infinity }],
  })
  assert.deepEqual(east.points, [])
  assert.deepEqual(north.points, [])
  assert.deepEqual(east.references, [])
})
