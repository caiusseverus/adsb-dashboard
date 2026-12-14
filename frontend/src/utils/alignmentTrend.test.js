import test from 'node:test'
import assert from 'node:assert/strict'
import { buildAlignmentTrend } from './alignmentTrend.js'
import { mergeChartHistoryPayload } from './chartHistory.js'

const window = { windowStartUs: 0, windowEndUs: 300e6 }
const burst = (i, error, fields = {}) => ({
  beam_center_us: (i + 1) * 1e6, event_seq: i + 1, residual_deg: error,
  icao: i % 2 ? 'B' : 'A', fit_eligible: true, sync_update_eligible: true, ...fields,
})
const series = fn => Array.from({ length: 30 }, (_, i) => burst(i, fn(i)))
const trend = fn => buildAlignmentTrend(series(fn), window)
test('narrow biased band requires ten samples and follows drift and widening', () => {
  const stable = trend(() => -2)
  assert.equal(stable.points[8].p05, null)
  assert.equal(stable.points[9].p95, -2)
  assert.equal(stable.points.at(-1).median, -2)
  const drift = trend(i => i / 2)
  assert.ok(drift.points.at(-1).median > drift.points[10].median)
  const widening = trend(i => i % 2 ? i : -i)
  assert.ok(widening.points.at(-1).p95 > widening.points[12].p95)
})
test('circular quantiles preserve the wrap and split at resets and gaps', () => {
  const wrapped = trend(i => i % 2 ? 179 : -179).points.at(-1)
  assert.equal(Math.abs(wrapped.median), 180)
  assert.equal(wrapped.p95 - wrapped.p05, 2)
  const rows = [burst(0, 1), burst(1, 8, { refinement_reset_rebase_active: true }), burst(14, 3)]
  const points = buildAlignmentTrend(rows, window).points
  assert.deepEqual(points.map(p => p.segment), [0, 1, 2])
  assert.deepEqual(points.map(p => p.count), [1, 1, 1])
})
test('bimodal distribution and support share aircraft and time filters, excluding reconstructed history', () => {
  const rows = series(i => i % 2 ? -8 : 8)
  rows.push(burst(30, 0, { fit_eligible: false }), burst(31, 0, { recomputed: true }), burst(500, 2))
  const result = buildAlignmentTrend(rows, window)
  assert.deepEqual(result.histogram.filter(b => b.count).map(b => b.count), [15, 15])
  assert.equal(result.aircraft, 2)
  assert.equal(result.support.reduce((n, b) => n + b.excluded, 0), 1)
  assert.equal(result.recomputedCount, 1)
  const focused = buildAlignmentTrend(rows, { ...window, selectedIcao: 'A' })
  assert.equal(focused.accepted, 15)
  assert.equal(focused.aircraft, 1)
})
test('overlapping cursor batches, reconnect and resets retain independent chart samples', () => {
  const all = series(i => i)
  const packet = (rows, delta) => ({
    iid: 1, epoch: 'first', chart_cursors: { delta },
    alignment_observations: rows, recorded_observations: rows.slice(-3),
  })
  const initial = packet(all.slice(0, 20), false)
  const incoming = packet(all.slice(18), true)
  const merged = mergeChartHistoryPayload(initial, incoming, 300, 3, 2)
  assert.equal(merged.recorded_observations.length, 3)
  assert.deepEqual(merged.alignment_observations, all)
  assert.deepEqual(mergeChartHistoryPayload(merged, incoming, 300, 1, 1).alignment_observations, all)
  const reset = { ...initial, epoch: 'new' }
  assert.equal(mergeChartHistoryPayload(merged, reset, 300, 3, 2), reset)
  const gap = { ...initial, chart_cursors: { delta: true, reset_required: true } }
  assert.equal(mergeChartHistoryPayload(merged, gap, 300, 3, 2), gap)
})
