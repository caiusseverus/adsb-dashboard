import assert from 'node:assert/strict'
import test from 'node:test'
import { degSuffix, msToDeg, rotationFacts } from './rotation.js'

test('a turn of 4.8264 s in rpm, degrees a second and ms per degree', () => {
  const { rpm, degPerS, msPerDeg } = rotationFacts(4.8264)
  assert.deepEqual([rpm.toFixed(2), degPerS.toFixed(1), msPerDeg.toFixed(1)], ['12.43', '74.6', '13.4'])
  assert.equal(rotationFacts(0), null)
})

test('timing errors as angles, as in the audit table', () => {
  for (const [ms, deg] of [[1, 0.075], [10, 0.746], [50, 3.73], [100, 7.46]]) {
    assert.ok(Math.abs(msToDeg(ms, 4.8264) - deg) < 0.005, `${ms} ms`)
  }
  assert.equal(degSuffix(10, 4.8264), ' (0.75°)')
  assert.equal(degSuffix(-50, 4.8264), ' (3.7°)')
  assert.equal(degSuffix(10, null), '')
})
