import test from 'node:test'
import assert from 'node:assert/strict'
import { replayFix, skyReplayFrame } from './mapReplay.js'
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

test('sky replay shares map interpolation and excludes future fixes and pre-window trails', () => {
  const points = [[150,90,1,900,0], [180,90,2,1000,0], [240,90,3,2000,1]]
  const runs = [{ icao: 'ABC', points }]
  const frame = skyReplayFrame(runs, 210, 180)
  assert.deepEqual(frame.tracks.ABC.map(p => p.ts), [180, 210])
  assert.equal(frame.aircraft[0].altitude, replayFix(points, 210, [0,0]).altitude)
  assert.equal(frame.aircraft[0].range_nm, 2.5)
  assert.equal(skyReplayFrame(runs, 241, 180).aircraft.length, 0)
})
