import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import test from 'node:test'
import { burstPoints, canMergeTimingDelta, chooseRadar, describeReason, errorBins, errorFigures, errorLimit, errorTrend, formatDeg, mergeTiming, radarTimingQuery, rotationDrift, syncSegments, syncState } from './radarTiming.js'

test('names why a sync is not usable in plain words, unknown reasons readably', () => {
  assert.equal(describeReason('residual_above_limit'), 'Misses too large')
  assert.equal(describeReason('rejects_most_frames'), 'Rejecting most frames')
  assert.equal(describeReason('candidate_delta_not_stable'), 'Candidate delta not stable')
  assert.equal(describeReason(null), null)
})

test('a radar has one of five sync states, with why it is not locked', () => {
  const of = sync => { const { label, tone, reason } = syncState(sync); return [label, tone, reason] }
  assert.deepEqual(of({ present: true, usable: true }), ['Locked', 'good', undefined])
  assert.deepEqual(of({ present: true, usable: false, holdover: true, not_usable: 'holdover' }), ['Holding', 'warn', 'Holding on its last good timing'])
  assert.deepEqual(of({ present: true, usable: false, not_usable: 'strict_gate_failed' }), ['Acquiring', 'warn', 'Failed the strict check'])
  assert.deepEqual(of({ present: false, usable: false, not_usable: 'model_waiting' }), ['Searching', 'none', 'Waiting for a sync or agreeing bursts'])
  assert.deepEqual(of(null), ['No data', 'none', undefined])
})

test('no part of the radar page has words of its own for the sync state', () => {
  for (const file of ['codesTable.js', 'radarOverview.js', 'radarList.js', 'radarConfidence.js', '../components/CodesPanel.jsx',
    '../components/RadarTimingWorkspace.jsx', '../components/RadarDiagnostics.jsx', '../components/RadarPanel.jsx', '../components/RadarTable.jsx', '../pages/RadarPage.jsx']) {
    const code = readFileSync(new URL(file, import.meta.url), 'utf8').replace(/^\s*(\/\/|\*).*$/gm, '')
    assert.doesNotMatch(code, /'(Synced|Holdover|Not synced|Usable|Not usable|Tracking|Not followed)'|not usable'|radars synced|usable model/, file)
  }
})

test('new bursts are added to those held, unless the server says to start again', () => {
  const first = { id: 2, server_ts: 1000, window_s: 900, cursor: { epoch: "a", seq: 2, delta: false }, bursts: [{ seq: 1, ts: 90 }, { seq: 2, ts: 990 }] }
  const delta = { id: 2, server_ts: 1100, window_s: 900, cursor: { epoch: "a", seq: 3, delta: true }, bursts: [{ seq: 3, ts: 1095 }] }
  assert.deepEqual(mergeTiming(first, delta).bursts.map(b => b.seq), [2, 3], 'older than the window: dropped')
  const reset = { ...delta, cursor: { seq: 1, delta: false, reset: true }, bursts: [{ seq: 1, ts: 1099 }] }
  assert.deepEqual(mergeTiming(first, reset).bursts.map(b => b.seq), [1])
  assert.equal(mergeTiming(first, { ...delta, id: 3 }).id, 3, 'another radar: replaced')
})

test('an unscoped, foreign or reset cursor is never merged', () => {
  const old = { id: 2, cursor: { epoch: 'a', seq: 3 }, bursts: [{ seq: 3, ts: 900 }] }
  const base = { id: 2, cursor: { epoch: 'a', seq: 5, delta: true }, bursts: [{ seq: 5, ts: 901 }] }
  assert.equal(radarTimingQuery(2, old), 'since_seq=3&cursor_epoch=a')
  assert.equal(radarTimingQuery(3, old), 'since_seq=0', 'other radar')
  for (const cursor of [{ seq: 5, delta: true }, { epoch: 'b', seq: 5, delta: true },
    { epoch: 'a', seq: 5, delta: true, reset: true }]) {
    const next = { ...base, cursor }
    assert.equal(canMergeTimingDelta(old, next), false)
    assert.deepEqual(mergeTiming(old, next).bursts, next.bursts)
  }
  const previousServer = { ...old, cursor: { seq: 3 } }
  assert.equal(radarTimingQuery(2, previousServer), 'since_seq=0', 'old servers get full requests')
  assert.equal(canMergeTimingDelta(previousServer, base), false, 'legacy cache is unsafe too')
})

test('the sync history becomes runs of one state', () => {
  const history = [
    { ts: 0, present: false, usable: false, not_usable: 'no_sync' },
    { ts: 15, present: false, usable: false, not_usable: 'no_sync' },
    { ts: 30, usable: true },
    { ts: 45, usable: true },
    { ts: 60, usable: false, holdover: true, not_usable: 'holdover' },
  ]
  assert.deepEqual(syncSegments(history, 100).map(s => [s.key, s.from, s.to, s.reason]), [
    ['searching', 0, 30, 'No sync yet'], ['locked', 30, 60, null], ['holding', 60, 100, 'Holding on its last good timing'],
  ])
})

test('bursts become points in minutes before now, far misses pinned at the edge, thinned evenly', () => {
  const bursts = [
    { ts: 940, residual_deg: 1, route: 'gated', usable: true },
    { ts: 970, residual_deg: null, route: 'seeded', usable: false },
    { ts: 1000, residual_deg: -45, route: 'seeded', usable: false },
  ]
  const points = burstPoints(bursts, 1000)
  assert.deepEqual(points.map(p => [p.minutes, p.miss, p.clipped]), [[-1, 1, false], [0, -30, true]])
  const many = Array.from({ length: 10 }, (_, i) => ({ ts: i, residual_deg: i, route: 'gated', usable: true }))
  assert.deepEqual(burstPoints(many, 10, { maxPoints: 4 }).map(p => p.actual), [0, 3, 6, 9], 'every third, counted back from the newest')
})

const miss = (residual_deg, usable = true, ts = 0) => ({ residual_deg, usable, ts })

test('the error chart reaches as far as most replies, not the strays', () => {
  assert.equal(errorLimit([]), 3)
  assert.equal(errorLimit([...Array(99).fill(miss(1)), miss(-150)]), 3)
  assert.equal(errorLimit([...Array(90).fill(miss(1)), ...Array(10).fill(miss(-5))]), 6)
  assert.equal(errorLimit(Array(10).fill(miss(90))), 30)
  assert.equal(errorLimit([miss(1), ...Array(50).fill(miss(90, false))]), 3, 'before the lock the errors mean little')
  assert.equal(errorLimit(Array(10).fill(miss(10, false))), 12, 'never locked: all there is')
})

test('the bars beside it count the same replies, by lock, strays in the end bars', () => {
  const bins = errorBins([miss(0.1), miss(0.1, false), miss(-0.1), miss(50), miss(-3, false), miss(null)], 3)
  assert.equal(bins.length, 24)
  assert.deepEqual([bins[11].locked, bins[11].other, bins[12].locked, bins[0].locked, bins[23].other], [1, 1, 1, 1, 1])
  assert.equal(bins.reduce((n, b) => n + b.locked + b.other, 0), 5)
})

test('the error of each minute is its median, with a break where there are few replies', () => {
  const trend = errorTrend([miss(1, true, 990), miss(2, true, 995), miss(9, true, 999), miss(80, false, 998), miss(4, true, 900)], 1000)
  assert.equal(trend.length, 15)
  assert.deepEqual(trend.at(-1), { minutes: -0.5, middle: 2 })
  assert.equal(trend.at(-2).middle, null)
})

test('the figures say how close replies came while locked, and how many missed', () => {
  const figures = errorFigures([miss(0.2), miss(-0.4), miss(1), miss(-12), miss(80, false), miss(null)])
  assert.deepEqual(figures, { replies: 4, median: 0.7, p90: 12, off: 1 })
  assert.deepEqual(errorFigures([]), { replies: 0, median: null, p90: null, off: 0 })
})

test('the rotation is shown from its median, only while locked', () => {
  const at = (ts, period_s, usable = true) => ({ ts, period_s, usable })
  const { rows, limit, known } = rotationDrift([at(0, 4.5, false), at(60, 4), at(120, 4.0003), at(180, 3.9999)], 240)
  assert.deepEqual(rows.map(row => row.ms && Number(row.ms.toFixed(3))), [null, 0, 0.3, -0.1])
  assert.deepEqual([limit, known, rows[1].minutes], [0.5, 3, -3])
  assert.equal(rotationDrift(null, 0).known, 0)
})

test('the radar shown is the one asked for, else the first usable, else the first', () => {
  const radars = [{ id: 4, beam: null }, { id: 5, beam: { usable: true } }]
  assert.equal(chooseRadar(radars, 4), 4)
  assert.equal(chooseRadar(radars, 9), 5)
  assert.equal(chooseRadar([{ id: 4 }], null), 4)
  assert.equal(chooseRadar([], 4), null)
  assert.deepEqual([formatDeg(0.123), formatDeg(null)], ['0.1°', '—'])
})
