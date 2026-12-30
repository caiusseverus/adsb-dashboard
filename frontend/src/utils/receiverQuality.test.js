import test from 'node:test'
import assert from 'node:assert/strict'
import { qualityPoint, signalPattern, percent } from './receiverQuality.js'

test('quality shares use totals and keep undefined ratios out of the charts', () => {
  const p = qualityPoint({ signal_measured: 1000, signal_zero: 2, signal_max: 1, signal_missing: 250,
    alt25: 99999, alt100: 1 })
  assert.equal(p.zero, 0.2)
  assert.equal(p.maximum, 0.1)
  assert.equal(p.missing, 20)
  assert.equal(percent(p.gillham), '<0.01%')
  assert.equal(qualityPoint({}).reports, null)
  const idle = qualityPoint({ signal_measured: 0, signal_missing: 0, signal_zero: 0, alt25: 0, alt100: 0 })
  assert.equal(idle.reports, 0)
  assert.equal(idle.gillham, null)
  assert.equal(idle.zero, null)
  assert.equal(idle.missing, null)
  assert.equal(qualityPoint({ signal_measured: 0, signal_missing: 2 }).missing, 100)
})

test('signal labels describe only occupied bytes', () => {
  const bins = Array(256).fill(0)
  assert.equal(signalPattern(bins), 'No measured bytes')
  bins[255] = 1
  assert.equal(signalPattern(bins), 'All 255')
  bins[0] = 1
  bins[5] = 3
  assert.equal(signalPattern(bins), '')
  bins[10] = 1
  assert.equal(signalPattern(bins), 'Values spaced in steps of 5')
  bins[12] = 1
  assert.equal(signalPattern(bins), '')
})
