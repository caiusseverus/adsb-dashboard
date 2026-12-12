import test from 'node:test'
import assert from 'node:assert/strict'
import { plausibleMotion, replayPosition, replaySegments } from './coverageReplay.js'
import { replayWindow } from './coverageFilters.js'

test('actual overhead crossing passes the receiver instead of drawing a ring', () => {
  const start = [0,97.5,2.9,32000,0], end = [60,277.4,4.4,32000,1]
  const mid = replayPosition(start,end,60 * 2.9 / 7.3)
  assert.ok(mid[2] < 0.01)
  assert.equal(mid[4],0)
  assert.equal(replayPosition(start,end,60)[4],1)
  assert.equal(replaySegments({points:[start,end]}).length,1)
})

test('north wrap, altitude and endpoints are continuous', () => {
  const a = [10,359,100,10000], b = [70,1,100,11000]
  const mid = replayPosition(a,b,40)
  assert.ok(mid[1] < 0.001 || mid[1] > 359.999)
  assert.ok(mid[2] < 100 && mid[2] > 99.98)
  assert.equal(mid[3],10500)
  assert.equal(replayPosition(b,b,70),b)
})

test('real impossible jumps are rejected on both feeds, even within receiver range', () => {
  assert.ok(!plausibleMotion(76.1,1059.8,312.7,120.4,60))
  assert.ok(!plausibleMotion(264.7,219,98.4,155.8,60))
  for (const interval_s of [10,60]) {
    const points = [[0,265,219,10000],[interval_s,265,218,10000],
      [interval_s*2,99,156,10000],[interval_s*3,99,157,10000]]
    const data = replayWindow({start_ts:0,interval_s,tracks:[{icao:'A',points}]})
    assert.deepEqual(data.tracks.map(t => t.points),[points.slice(0,2),points.slice(2)])
  }
})

test('short outlier, missing fixes, time gaps and altitude jumps break the entire trail', () => {
  const a = [0,90,100,3000], b = [1,90,100,3000], c = [3,90,100,3000], d = [4,90,100,3000]
  for (const bad of [[2,270,100,3000],[2,90,100,30000],[2,90,1000,3000],[2,NaN,100,3000]]) {
    assert.deepEqual(replaySegments({points:[a,b,bad,c,d]},300).map(t => t.points),[[a,b],[c,d]])
  }
  assert.equal(replaySegments({points:[a,[181,90,100,3000]]}).length,0)
  assert.equal(replaySegments({points:[a,a]}).length,0)
  assert.equal(replaySegments({points:[a,b]},50).length,0)
})
