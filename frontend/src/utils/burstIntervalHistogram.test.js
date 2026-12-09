import assert from 'node:assert/strict'
import test from 'node:test'
import { buildBurstIntervalHistogram } from './burstIntervalHistogram.js'

test('pools adjacent gaps within each aircraft and preserves missed-sweep multiples', () => {
  const first = [8_000_000, 0, 4_000_000, 4_000_000, 16_000_000]
  const second = [2_000_000, 7_050_000, 12_100_000]
  const result = buildBurstIntervalHistogram([
    { arrivals_us: first },
    { arrivals_us: second },
    { arrivals_us: [5_000_000] },
  ], 50, 10)

  assert.equal(result.samples, 5)
  assert.equal(result.maxCount, 2)
  assert.deepEqual(result.bins.filter(bin => bin.count > 0), [
    { intervalS: 4, count: 2 },
    { intervalS: 5.05, count: 2 },
    { intervalS: 8, count: 1 },
  ])
  assert.deepEqual(first, [8_000_000, 0, 4_000_000, 4_000_000, 16_000_000])
})

test('reports positive intervals outside the displayed range and ignores invalid times', () => {
  const result = buildBurstIntervalHistogram([
    { arrivals_us: [null, 0, 10_000_000, Infinity, 10_025_000, 'not a timestamp'] },
    {},
  ], 25, 10)

  assert.equal(result.samples, 1)
  assert.equal(result.outside, 1)
  assert.equal(result.bins[1].count, 1)
  assert.deepEqual(result.bins.at(-1), { intervalS: 10, count: 0 })
})
