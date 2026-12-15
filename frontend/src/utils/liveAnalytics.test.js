import test from 'node:test'
import assert from 'node:assert/strict'
import { buildWindow, fiveMinuteChanges, formatMinute, signed, summarize } from './liveAnalytics.js'

const row = (minute, mean) => ({ minute, mean, min: 0, max: mean + 1, ac_total: mean * 2 })

test('UTC rollover, partial minute exclusion and live precedence over stored records', () => {
  const rows = buildWindow([row(1439, 5)], [row(1439, 0), row(1440, 999)], 1440, 15)
  assert.equal(rows.length, 15)
  assert.equal(formatMinute(rows.at(-1).minute), '23:59')
  assert.equal(rows.at(-1).mean, 0)
  assert.equal(rows[0].mean, null)
  assert.equal(summarize(rows).peak, 1)
})

test('day comparisons use only matching minutes and retain real zero values', () => {
  const rows = buildWindow([row(1, 0), row(3, 20)], [row(1441, 10), row(1442, 40)], 1444, 3)
  assert.deepEqual(summarize(rows), {
    count: 2, last: 1442, mean: 25, peak: 41, paired: 1, rate: 10, priorRate: 0,
    aircraft: 20, priorAircraft: 0,
  })
  assert.equal(summarize([]).mean, null)
  assert.equal(summarize([]).peak, null)
})

test('five minute changes require ten completed observations without gaps', () => {
  const data = Array.from({length: 11}, (_, i) => row(i, i))
  assert.deepEqual(fiveMinuteChanges(data), { aircraft: 10, messages: 5 })
  assert.deepEqual(fiveMinuteChanges(data.slice(1)), {})
  data[3].minute = -1
  assert.deepEqual(fiveMinuteChanges(data), {})
  assert.equal(signed(-0.01), '0')
  assert.equal(signed(2.71), '+2.7')
})
