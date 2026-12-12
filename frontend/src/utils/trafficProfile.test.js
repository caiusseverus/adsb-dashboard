import test from 'node:test'
import assert from 'node:assert/strict'
import { compareWindow, summarize, DAY, unusualHours, weekdayProfile } from './trafficProfile.js'

const row = (start, minutes, n) => ({start, minutes, aircraft: minutes * n, peak: n,
  military: minutes, rate_sum: 100 * minutes})

test('partial observations are weighted by minute and exclude the end boundary', () => {
  const rows = [row(0, 15, 10), row(900, 5, 30), row(3600, 15, 80)]
  const result = summarize(rows, 0, 3600)
  assert.equal(result.mean, 15)
  assert.equal(result.peak, 30)
  assert.equal(result.minutes, 20)
  assert.equal(summarize(rows, 1800, 900), null)
  assert.equal(summarize([row(0, 15, 0)], 0, 900).perAircraft, null)
})

test('weekday median excludes poorly observed and unrelated days', () => {
  const rows = [row(0, 15, 0), row(-DAY, 15, 50), row(-7*DAY, 15, 20),
    row(-14*DAY, 10, 55), row(-21*DAY, 15, 10)]
  const result = compareWindow(rows, 0, 900, 'typical')
  assert.equal(result.baseline.mean, 15)
  assert.equal(result.count, 2)
  assert.equal(result.actual.mean, 0)
  assert.equal(compareWindow(rows, 0, 900, '1').baseline.mean, 50)
})


test('weekday profile excludes selection and sparse hours, Monday first', () => {
  const monday = Date.parse('2026-03-30T00:00:00Z') / 1000
  const rows = [0, 7, 14, 21].flatMap(days => [0, 900, 1800, 2700].map(offset =>
    row(monday - days * DAY + offset, days === 21 ? 3 : 15, days)))
  assert.deepEqual(weekdayProfile(rows, monday, 'mean')[0], {count: 2, value: 10.5})
  const period = {actual: {mean: 50, completeness: 100}, baseline: {mean: 100}, count: 3}
  assert.deepEqual(unusualHours([{...period, count: 2}, period]), [{hour: 1, change: -50}])
})
