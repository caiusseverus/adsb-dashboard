import test from 'node:test'
import assert from 'node:assert/strict'
import { closestApproach } from './closestApproach.js'

const fix = (ts, lon, altitude = 5000) => ({ ts, lon, lat: 0, altitude })

test('interpolates asynchronous tracks and reports simultaneous separation', () => {
  const c = closestApproach([fix(0, -.01), fix(10, .01)], [fix(2, 0, 5500), fix(12, 0, 5500)])
  assert.equal(c.ts, 5)
  assert.ok(c.horizontal < .001 && Math.abs(c.vertical - 500) < .01)
  assert.ok(Math.abs(c.distance - .0823) < .001)
})

test('bounds the estimate to shared coverage and handles stationary pairs', () => {
  const own = [fix(0, 0), fix(10, 0)]
  assert.equal(closestApproach(own, [fix(5, .02), fix(15, 0)]).ts, 10)
  assert.ok(Math.abs(closestApproach(own, [fix(0, 1), fix(10, 1)]).distance - 60.04) < .01)
  for (const other of [[], [fix(11, 0), fix(15, 0)], [fix(0, 0), fix(16, 0)],
    [fix(0, 0), fix(5, null), fix(10, 0)], [fix(0, 0), fix(5, 0, null)]]) {
    assert.equal(closestApproach(own, other), null)
  }
})
