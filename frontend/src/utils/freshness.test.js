import test from 'node:test'
import assert from 'node:assert/strict'
import { bandLabels, completeShare, freshnessPoint, freshnessTable, percentTicks, trafficPoints, changeSentence, comparisonPoints, periodRange, periodsProblem, stretches, noPositions } from './freshness.js'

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

test('a comparison is put in words only as far as it can be told', () => {
  assert.equal(changeSentence({ before: 44.2, after: 52.1 }), 'More positions received after the change: 52% against 44%, at the same traffic.')
  assert.equal(changeSentence({ before: 52, after: 47 }), 'Fewer positions received after the change: 47% against 52%, at the same traffic.')
  assert.match(changeSentence({ before: 50.4, after: 54.4 }), /^No clear difference in positions received: 50% before, 54% after/)
})

test('both periods are drawn where both have a figure', () => {
  const points = [[0, 90, null], [20, 80, 70], [60, 50, 40]].map(([aircraft, a, b]) => ({ aircraft, before: [a], after: [b] }))
  assert.deepEqual(comparisonPoints({ step: 20, points }, 0).map(p => [p.middle, p.before, p.after]), [[30, 80, 70], [50, undefined, undefined], [70, 50, 40]])
  assert.deepEqual(comparisonPoints({ step: 20, points: [] }, 0), [])
})

test('the times between changes can be chosen', () => {
  const notes = [{ ts: 50000, label: 'Gain 16' }, { ts: 10000, label: 'Filter' }, { ts: 50900, label: 'New cable' }, { ts: 90000, label: 'Gain 18' }]
  assert.deepEqual(stretches(notes), [
    { value: '90600-', label: '“Gain 18”, until now' }, { value: '51500-89400', label: '“Gain 16, New cable”' },
    { value: '10600-49400', label: '“Filter”' }, { value: '-9400', label: 'Before “Filter”' }])
  assert.deepEqual(stretches([]), [])
})

test('periods in the address, and those that cannot be compared', () => {
  assert.deepEqual([periodRange('5-9'), periodRange('5-'), periodRange('-9')], [{ start: 5, end: 9 }, { start: 5, end: 0 }, { start: 0, end: 9 }])
  assert.deepEqual([periodRange('-'), periodRange('a-9'), periodRange(null)], [null, null, null])
  const problem = (a, b) => periodsProblem(periodRange(a), periodRange(b), 100, 10)
  assert.equal(problem('20-40', '40-'), null)
  assert.equal(problem('60-', '-40'), null)
  assert.match(problem('20-20', '40-'), /end after/)
  assert.match(problem('20-50', '40-'), /overlap/)
  assert.match(problem('1-9', '40-'), /30 days/)
})

test('two periods are named first and second', () => {
  assert.equal(changeSentence({ before: 40, after: 50 }, ['first', 'second'], 'in the second period'), 'More positions received in the second period: 50% against 40%, at the same traffic.')
  assert.match(changeSentence({ before: 40, after: 41 }, ['in the first period', 'in the second']), /40% in the first period, 41% in the second,/)
})

test('it says why positions cannot be compared, and whether waiting helps', () => {
  const since = Date.UTC(2026, 11, 31, 17, 33) / 1000
  const side = (minutes, end) => ({ minutes, end })
  const data = { timed: true, positions_since: since, before: side(0, since - 3000), after: side(50, since + 3000) }
  assert.match(noPositions(data, true), /recorded them since 31 Dec 2026, 17:33 UTC\. The other figures can\.$/)
  assert.doesNotMatch(noPositions(data, false), /other figures/)
  assert.match(noPositions({ ...data, positions_since: null, before: side(100, since) }, false), /^Not enough recorded/)
  assert.match(noPositions({ ...data, before: side(0, since + 600) }, true), /^Not enough positions recorded/)
  assert.match(noPositions({ ...data, timed: false }, true), /readsb/)
})
