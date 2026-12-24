import test from 'node:test'
import assert from 'node:assert/strict'
import { autoLimits, mergeRaster } from './receiverRasterData.js'

const day = 86400
const today = day * 20000
const meta = { metric: 'msgs', bucket: 1, local_from_ts: today - day }
function snapshot(days) {
  const dates = Array.from({ length: days }, (_, i) =>
    new Date((today - i * day) * 1000).toISOString().slice(0, 10))
  const rows = dates.map((_, i) => [i * 10, ...Array(1439).fill(null)])
  return mergeRaster(null, { ...meta, dates, rows, now: today + 60,
    cursor: today + 60, baseline: Array(1440).fill(null) }, days, 1)
}

test('quiet periods and delayed minutes preserve completed rows', () => {
  const initial = snapshot(365)
  const gap = mergeRaster(initial, { ...meta, now: today + 120, cursor: initial.cursor,
    changes: [] }, 365, 1)
  assert.deepEqual([gap.dirty.left, gap.dirty.right], [2, 3])
  assert.equal(gap.stats, initial.stats)
  const next = mergeRaster(gap, { ...meta, now: gap.now, cursor: gap.now,
    changes: [[initial.cursor, 42]] }, 365, 1)
  assert.equal(next.rows[0][1], 42)
  assert.equal(initial.rows[0][1], null)
  assert.equal(next.stats[0].high, 42)
  assert.ok(next.rows.slice(1).every((row, i) => row === initial.rows[i + 1]))
  assert.deepEqual([next.dirty.left, next.dirty.right], [1, 2])
})

test('UTC rollover keeps separate historical medians and accepts late corrections', () => {
  const initial = snapshot(4)
  const update = { ...meta, now: today + day, cursor: today + day, changes: [] }
  const next = mergeRaster(initial, update, 4, 1)
  assert.equal(next.rows[1], initial.rows[0])
  assert.equal(next.references[0][0], 5)
  assert.equal(next.references[3][0], 20)
  const corrected = mergeRaster(next, { ...update, changes: [[today, 6]] }, 4, 1)
  assert.equal(corrected.references[0][0], 8)
  assert.equal(corrected.dirty, null)
})

test('the automatic scale fits a quiet station and ignores a single spike', () => {
  const rows = Array.from({ length: 7 }, () => Array.from({ length: 1440 }, (_, i) => i % 5 ? 100 + i % 151 : null))
  rows[2][701] = 90000
  assert.deepEqual(autoLimits(rows), [100, 250])
  assert.equal(autoLimits([[null, null]]), null)
  assert.deepEqual(autoLimits([[4, null, 4]]), [3, 5])
})

test('a new minute does not move the automatic scale', () => {
  const rows = [Array.from({ length: 1440 }, (_, i) => i < 900 ? 200 + 50 * Math.sin(i / 60) : null)]
  const before = autoLimits(rows)
  rows[0][900] = 231.7
  assert.deepEqual(autoLimits(rows), before)
})
