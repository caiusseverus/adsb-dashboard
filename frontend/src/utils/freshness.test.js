import test from 'node:test'
import assert from 'node:assert/strict'
import { bandLabels, completeShare, freshnessPoint, freshnessTable, percentTicks, trafficPoints } from './freshness.js'

const adsb = { n: [100, 10, 0, 40, 50], complete: [90, 5, 0, 20, 0], values: { position: { fresh: [95, 5, 0, 30, 0], age_s: 1.2 } } }

test('shares are by distance and overall, and say when there is little to go on', () => {
  const table = freshnessTable(adsb, 4)
  assert.equal(table.total, 200)
  assert.equal(table.unplaced, 25)
  const [position] = table.values
  assert.deepEqual(position.bands.map(c => c.share), [95, 50, null, 75])
  assert.deepEqual(position.bands.map(c => c.few), [false, true, true, false])
  assert.equal(position.all.share, 65)
  assert.equal(table.complete.all.share, 57.5)
  assert.equal(completeShare({ adsb }), 57.5)
  assert.equal(completeShare(null), null)
  assert.equal(completeShare({ adsb: { n: [0], complete: [0] } }), null)
})

test('history leaves gaps where nothing or too little was heard', () => {
  assert.equal(freshnessPoint({ ts: 1, minutes: 0 }).complete, undefined)
  const p = freshnessPoint({ ts: 1, minutes: 2, ...adsb })
  assert.deepEqual([p.complete, p.band0, p.band1, p.band2, p.band3, p.band4], [57.5, 90, null, null, 50, undefined])
  assert.deepEqual(bandLabels([50, 100, 150]), ['0–50 nm', '50–100 nm', '100–150 nm', '150+ nm'])
})

test('percentage axes have even steps and end at 100', () => {
  assert.deepEqual(percentTicks([73, null, undefined, 98]), [70, 80, 90, 100])
  assert.deepEqual(percentTicks([35]), [20, 40, 60, 80, 100])
  assert.deepEqual(percentTicks([100]), [90, 100])
  assert.deepEqual(percentTicks([0]), [0, 20, 40, 60, 80, 100])
})

test('positions received are kept by distance, with gaps where nothing was recorded', () => {
  const p = freshnessPoint({ ts: 1, minutes: 1, ...adsb, received: [91.2, null, null, 20] })
  assert.deepEqual([p.received0, p.received1, p.received3], [91.2, null, 20])
  assert.equal(freshnessPoint({ ts: 1, minutes: 1, ...adsb }).received0, undefined)
  const points = trafficPoints({ step: 20, points: [
    { aircraft: 20, minutes: 12, timed: [900], received: [90, 80] }, { aircraft: 80, minutes: 30, timed: [900], received: [60, null] }] })
  assert.deepEqual(points.map(p => [p.middle, p.received0, p.received1]), [[30, 90, 80], [50, undefined, undefined], [70, undefined, undefined], [90, 60, null]])
  assert.deepEqual(trafficPoints(null), [])
  assert.deepEqual(trafficPoints({ step: 20, points: [] }), [])
})
