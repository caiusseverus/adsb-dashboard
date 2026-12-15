import test from 'node:test'
import assert from 'node:assert/strict'
import { direction, rangeBearing, verticalSpeed, sampleRates } from './liveTraffic.js'

test('track and bearing handle north, wraparound and missing values', () => {
  assert.equal(direction(0), '0° N')
  assert.equal(direction(359.8), '0° N')
  assert.equal(direction(-45), '315° NW')
  assert.equal(direction(null), '—')
  assert.equal(rangeBearing(0, 90), '0 nm · 90° E')
  assert.equal(rangeBearing(5, null), '5 nm')
  assert.equal(rangeBearing(null, null), '—')
})

test('vertical speed distinguishes zero, missing, climb and descent', () => {
  assert.equal(verticalSpeed(0), '0 fpm')
  assert.equal(verticalSpeed(null), '—')
  assert.equal(verticalSpeed(1024), '↑ 1,024 fpm')
  assert.equal(verticalSpeed(-640), '↓ 640 fpm')
})

test('recent message rates account for elapsed time, gaps, resets and departures', () => {
  let history = new Map()
  function update(time, count) {
    const frame = sampleRates(history, [{ icao: 'ABC', msg_count: count }], time)
    history = frame.samples
    return frame.rates.get('ABC')
  }
  assert.equal(update(0, 2), undefined)
  assert.equal(update(500, 4), undefined)
  assert.equal(update(2000, 12), 5)
  assert.equal(update(4000, 12), 2.5)
  assert.equal(update(6000, 12), 0)
  assert.equal(update(7000, 1), undefined)
  assert.equal(update(11000, 55), undefined)
  history = sampleRates(history, [], 11500).samples
  assert.equal(update(12000, 100), undefined)
})
