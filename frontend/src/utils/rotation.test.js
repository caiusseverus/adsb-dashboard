import assert from 'node:assert/strict'
import test from 'node:test'
import { degSuffix, describeRotation, msToDeg, rotationFacts } from './rotation.js'

test('a turn of 4.8264 s in rpm, degrees a second and ms per degree', () => {
  assert.equal(describeRotation(4.8264), '12.43 rpm · 74.6°/s · 13.4 ms per degree')
  assert.equal(rotationFacts(0), null)
  assert.equal(describeRotation(null), null)
})

test('timing errors as angles, as in the audit table', () => {
  for (const [ms, deg] of [[1, 0.075], [10, 0.746], [50, 3.73], [100, 7.46]]) {
    assert.ok(Math.abs(msToDeg(ms, 4.8264) - deg) < 0.005, `${ms} ms`)
  }
  assert.equal(degSuffix(10, 4.8264), ' (0.75°)')
  assert.equal(degSuffix(-50, 4.8264), ' (3.7°)')
  assert.equal(degSuffix(10, null), '')
})
