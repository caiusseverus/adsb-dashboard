import test from 'node:test'
import assert from 'node:assert/strict'
import { replayFix } from './mapReplay.js'
import { replaySegments } from './coverageReplay.js'

test('map replay interpolates within runs and leaves gaps empty', () => {
  const points = [[0, 90, 1, 1000], [10, 90, 2, 1100], [20, 90, 3, 1200],
    [300, 90, 4, 1300], [310, 90, 5, 1400]]
  const runs = replaySegments({points})
  assert.equal(runs.length, 2)
  const fix = replayFix(runs[0].points, 15, [0, 0])
  assert.equal(fix.altitude, 1150)
  assert.ok(Math.abs(fix.lon - 2.5 / 60) < 0.001)
  assert.ok(runs.every(run => !replayFix(run.points, 100, [0, 0])))
})
