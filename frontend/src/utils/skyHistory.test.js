import test from 'node:test'
import assert from 'node:assert/strict'
import { analyzeSky, signalColor, SIGNAL_LIMITS, MISSING_COLOR } from './skyHistory.js'

test('sky cells include north wrap, preserve zero signal and ignore missing signal for medians', () => {
  const result = analyzeSky([[360, 10, 6000, -30], [1, 10, 6000, 0], [0, 10, 6000, null],
    [359.9, 10, 6000, -12], [80, 200, 35000, -20], [0, 1, null, -10]], 0)
  assert.equal(result.dots.length, 4)
  assert.equal(result.peak, 3)
  assert.equal(result.cells.size, 2)
  assert.equal(result.cells.get(5).median, -15)
  assert.equal(result.sectors[0].median, -12)
  assert.equal(result.bands[2].count, 4)
  assert.ok(result.relative[0] < result.relative[1])
})

test('overhead is in the top cell and equal signal readings use the fixed scale', () => {
  const result = analyzeSky([[90, 0, 5000, -15], [90, 1, 400, 0]], 500)
  assert.equal(result.cells.get(90 * 90 + 89).count, 1)
  assert.equal(result.bands.at(-1).count, 1)
  assert.equal(result.relative, null)
  assert.equal(signalColor(null, SIGNAL_LIMITS), MISSING_COLOR)
  assert.equal(signalColor(-100, SIGNAL_LIMITS), signalColor(-45, SIGNAL_LIMITS))
  assert.equal(new Set([-35, -25, -15, -5, 0].map(n => signalColor(n, SIGNAL_LIMITS))).size, 5)
})
